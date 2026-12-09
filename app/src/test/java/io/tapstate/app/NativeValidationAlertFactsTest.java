package io.tapstate.app;

import io.tapstate.core.validation.ValidationError;
import io.tapstate.core.validation.ValidationMode;
import io.tapstate.core.validation.ValidationOwner;
import io.tapstate.core.validation.ValidationRunIdentity;
import io.tapstate.spi.store.ValidationReportAdmission;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.UUID;
import java.util.List;
import java.util.Map;
import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.core.validation.ValidationReportMetadata;

import static org.assertj.core.api.Assertions.assertThat;

class NativeValidationAlertFactsTest {
    private final ValidationReportAdmission.Task task = new ValidationReportAdmission.Task("cluster", "flow", "task", UUID.randomUUID());
    private final ValidationOwner owner = new ValidationOwner("cluster", "flow", "node", "boot", 1, 1, 1);
    private final ValidationRunIdentity run = new ValidationRunIdentity(owner, "task", "run", ValidationMode.FULL, "spec", 1, "rules");
    private final ValidationReportAdmission.Start original = new ValidationReportAdmission.Start(task, 1, 2, UUID.randomUUID().toString(), run);
    private final NativeValidationAlertFacts.Occurrence attempt = NativeValidationAlertFacts.Occurrence.command(task, ValidationMode.FULL, original.commandId());

    @Test void laterDefinitiveAdmissionRefusalReplacesThePreliminarySchedulerBound() {
        var scheduler = scheduler();
        var refused = new NativeValidationAlertFacts.Failure(attempt, NativeValidationAlertFacts.Source.ORIGINAL_RUN,
                1, null, Instant.EPOCH.plusSeconds(2), original, ValidationError.INVALID_CONTRACT.code(), null, 3);
        assertThat(scheduler.combine(refused)).isEqualTo(refused);
        assertThat(refused.combine(scheduler)).isEqualTo(refused);
    }

    @Test void schedulerCodeCannotNameAnUncodedOriginalFailure() {
        var terminal = new NativeValidationAlertFacts.Failure(attempt, NativeValidationAlertFacts.Source.ORIGINAL_RUN,
                1, run.runId(), Instant.EPOCH.plusSeconds(2), original, null, null, 3);
        var correlated = scheduler().combine(terminal);
        assertThat(correlated).isEqualTo(terminal);
        assertThat(correlated.errorCode()).isEqualTo(ValidationError.UNEXPECTED_FAILURE.code());
    }

    @Test void anOriginalRunOutranksASuccessorAndCanRetainItsEarlierDiagnostic() {
        var diagnosis = new ValidationReportMetadata.Failure(ValidationError.READ_FAILED.code(), Map.of("table", "orders"),
                "failure", "read failed", "stack", false);
        var successor = new NativeValidationAlertFacts.Failure(attempt, NativeValidationAlertFacts.Source.SUCCESSOR,
                1, run.runId(), Instant.EPOCH, original, ValidationError.READ_FAILED.code(), diagnosis, 5);
        var direct = new NativeValidationAlertFacts.Failure(attempt, NativeValidationAlertFacts.Source.ORIGINAL_RUN,
                2, run.runId(), Instant.EPOCH.plusSeconds(1), original, null, null, 7);
        for (var combined : List.of(successor.combine(direct), direct.combine(successor))) {
            assertThat(combined.source()).isEqualTo(NativeValidationAlertFacts.Source.ORIGINAL_RUN);
            assertThat(combined.revision()).isEqualTo(2);
            assertThat(combined.originalCode()).isEqualTo(ValidationError.READ_FAILED.code());
            assertThat(combined.localDiagnosis()).isEqualTo(diagnosis);
            assertThat(combined.firstLaterFullSequence()).isEqualTo(5);
            assertThat(combined.occurredAt()).isEqualTo(direct.occurredAt());
        }
    }

    @Test void distinctOriginalPermissionsKeepTheLaterRecoveryBound() {
        var next = new ValidationReportAdmission.Start(task, 1, 3, original.commandId(), run);
        var earlier = new NativeValidationAlertFacts.Failure(attempt, NativeValidationAlertFacts.Source.ORIGINAL_RUN,
                1, null, Instant.EPOCH, original, null, null, 4);
        var later = new NativeValidationAlertFacts.Failure(attempt, NativeValidationAlertFacts.Source.SUCCESSOR,
                1, null, Instant.EPOCH, next, null, null, 8);
        assertThat(earlier.combine(later).firstLaterFullSequence()).isEqualTo(8);
        assertThat(later.combine(earlier).firstLaterFullSequence()).isEqualTo(8);
    }

    @Test void commandAndDiscoveryObservationsAtEqualAuthorityKeepTheEarliestBound() {
        var first = scheduler();
        var later = new NativeValidationAlertFacts.Failure(attempt, NativeValidationAlertFacts.Source.SUCCESSOR,
                2, null, Instant.EPOCH.plusSeconds(1), null, null, null, 4);
        assertThat(first.combine(later).firstLaterFullSequence()).isEqualTo(2);
        assertThat(first.combine(later).source()).isEqualTo(NativeValidationAlertFacts.Source.SUCCESSOR);
        assertThat(first.combine(later).originalCode()).isEqualTo(first.originalCode());
    }

    @Test void recoveryNeedsACompleteFullRunFromTheOriginalTaskGeneration() {
        var failure = scheduler();
        var success = new MongoConfigurationDomain.ValidationSuccessCompletion("full", original, Instant.EPOCH.plusSeconds(1));
        var complete = new NativeValidationAlertFacts.Snapshot(List.of(failure), true);
        assertThat(complete.provesRecovery(attempt, failure.errorCode(), success)).isTrue();
        assertThat(new NativeValidationAlertFacts.Snapshot(List.of(failure), false)
                .provesRecovery(attempt, failure.errorCode(), success)).isFalse();
        var incremental = new ValidationRunIdentity(owner, "task", "incremental", ValidationMode.INCREMENTAL, "spec", 1, "rules");
        var incrementalStart = new ValidationReportAdmission.Start(task, 1, 8, "incremental", incremental);
        assertThat(complete.provesRecovery(attempt, failure.errorCode(),
                new MongoConfigurationDomain.ValidationSuccessCompletion("incremental", incrementalStart, Instant.EPOCH))).isFalse();
        var replacedTask = new ValidationReportAdmission.Task("cluster", "flow", "task", UUID.randomUUID());
        var replacementStart = new ValidationReportAdmission.Start(replacedTask, 1, 8, "replacement", run);
        assertThat(complete.provesRecovery(attempt, failure.errorCode(),
                new MongoConfigurationDomain.ValidationSuccessCompletion("new-generation", replacementStart, Instant.EPOCH))).isFalse();
    }

    @Test void recoveryRequiresTheOpenedOccurrenceAndEveryIndependentSameCauseBound() {
        var opened = scheduler();
        var sibling = NativeValidationAlertFacts.Occurrence.command(task, ValidationMode.INCREMENTAL, "sibling");
        var laterFailure = new NativeValidationAlertFacts.Failure(sibling, NativeValidationAlertFacts.Source.ORIGINAL_RUN,
                1, "sibling-run", Instant.EPOCH, null, opened.errorCode(), null, 5);
        var snapshot = new NativeValidationAlertFacts.Snapshot(List.of(opened, laterFailure), true);
        var tooEarly = new MongoConfigurationDomain.ValidationSuccessCompletion("early", original, Instant.EPOCH);
        assertThat(snapshot.provesRecovery(attempt, opened.errorCode(), tooEarly)).isFalse();
        var later = new ValidationReportAdmission.Start(task, 1, 5, "later", run);
        assertThat(snapshot.provesRecovery(attempt, opened.errorCode(),
                new MongoConfigurationDomain.ValidationSuccessCompletion("later", later, Instant.EPOCH))).isTrue();
        assertThat(snapshot.provesRecovery(NativeValidationAlertFacts.Occurrence.command(task, ValidationMode.FULL, "unseen"),
                opened.errorCode(), new MongoConfigurationDomain.ValidationSuccessCompletion("later", later, Instant.EPOCH))).isFalse();
        assertThat(snapshot.provesRecovery(attempt, "other-code",
                new MongoConfigurationDomain.ValidationSuccessCompletion("later", later, Instant.EPOCH))).isFalse();
    }

    @Test void unrelatedTasksAndDifferentCausesCannotPreventTheOriginalRecovery() {
        var opened = scheduler();
        var otherTask = new ValidationReportAdmission.Task("cluster", "flow", "other", UUID.randomUUID());
        var other = new NativeValidationAlertFacts.Failure(NativeValidationAlertFacts.Occurrence.command(otherTask,
                ValidationMode.FULL, "other"), NativeValidationAlertFacts.Source.SCHEDULER,
                1, null, Instant.EPOCH, null, opened.errorCode(), null, 100);
        var differentCause = new NativeValidationAlertFacts.Failure(attempt, NativeValidationAlertFacts.Source.SCHEDULER,
                1, null, Instant.EPOCH, null, ValidationError.OWNER_NOT_AUTHORIZED.code(), null, 100);
        var snapshot = new NativeValidationAlertFacts.Snapshot(List.of(opened, other, differentCause), true);
        assertThat(snapshot.provesRecovery(attempt, opened.errorCode(),
                new MongoConfigurationDomain.ValidationSuccessCompletion("complete", original, Instant.EPOCH))).isTrue();
    }

    private NativeValidationAlertFacts.Failure scheduler() {
        return new NativeValidationAlertFacts.Failure(attempt, NativeValidationAlertFacts.Source.SCHEDULER,
                1, null, Instant.EPOCH, null, ValidationError.VALUE_LIMIT_EXCEEDED.code(), null, 2);
    }
}
