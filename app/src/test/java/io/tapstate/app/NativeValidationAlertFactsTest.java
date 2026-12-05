package io.tapstate.app;

import io.tapstate.core.validation.ValidationError;
import io.tapstate.core.validation.ValidationMode;
import io.tapstate.core.validation.ValidationOwner;
import io.tapstate.core.validation.ValidationRunIdentity;
import io.tapstate.spi.store.ValidationReportAdmission;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.UUID;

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

    private NativeValidationAlertFacts.Failure scheduler() {
        return new NativeValidationAlertFacts.Failure(attempt, NativeValidationAlertFacts.Source.SCHEDULER,
                1, null, Instant.EPOCH, null, ValidationError.VALUE_LIMIT_EXCEEDED.code(), null, 2);
    }
}
