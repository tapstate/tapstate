package io.tapstate.adapters.mongostore;

import io.tapstate.core.alerting.AlarmKey;
import io.tapstate.core.alerting.AlarmSeverity;
import io.tapstate.core.alerting.AlertChannelPolicy;
import io.tapstate.core.alerting.AlertError;
import io.tapstate.core.alerting.AlertInput;
import io.tapstate.core.alerting.AlertIntent;
import io.tapstate.core.alerting.AlertOwnership;
import io.tapstate.core.alerting.AlertRule;
import io.tapstate.core.alerting.AlertSignal;
import io.tapstate.core.alerting.AlertSnapshot;
import io.tapstate.core.alerting.AlertStateRecord;
import io.tapstate.core.alerting.BuiltinAlarmTypes;
import io.tapstate.core.alerting.ValidationFaultEvidence;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.validation.ValidationMode;
import io.tapstate.core.validation.ValidationRunIdentity;
import io.tapstate.spi.store.AlertStore;
import io.tapstate.spi.store.ValidationReportAdmission.Start;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class MongoValidationAlertProofTest {
    private static final Instant AT = Instant.parse("2026-12-04T12:34:56Z");
    private static final Start ORIGINAL = MongoValidationSuccessHandoffStoreTest.start("cluster", "original");
    private static final AlarmKey.Scope SCOPE = new AlarmKey.Scope("installation", "cluster");
    private static final ValidationFaultEvidence.Task TASK = new ValidationFaultEvidence.Task(
            ORIGINAL.task().pipelineId(), ORIGINAL.task().taskId(), ORIGINAL.task().generation(), "TS0300015");

    @Test
    void bookkeepingWithoutANewSignalMustKeepTheSameFailureEvidence() {
        var evidence = failure();
        var before = head(evidence);
        var unchanged = new AlertStore.StateChange(1, before, head(evidence), List.of(), null);
        assertThatCode(() -> MongoAlertCoordinator.requireValidationSignal(unchanged)).doesNotThrowAnyException();
        var replaced = evidence.failed("b".repeat(64), "replacement", AT.plusSeconds(1), 2);
        var substitution = new AlertStore.StateChange(1, before, head(replaced), List.of(), null);
        assertThatThrownBy(() -> MongoAlertCoordinator.requireValidationSignal(substitution))
                .isInstanceOfSatisfying(TapstateException.class, error ->
                        assertThat(error.args()).containsEntry("action", "validation-fault-substitution"));
    }

    @Test
    void aNewFailureAndAnEligibleSuccessCarryTheirOwnSignalAndResult() {
        var input = failedInput();
        var first = new AlertStore.StateChange(0, null, head(input.apply(null)), List.of(), signal(input, AlertSignal.Condition.BAD),
                new AlertStore.EvaluationProof(null, () -> {}, new AlertStore.ValidationEvaluation(input, null, null)));
        assertThatCode(() -> MongoAlertCoordinator.requireValidationSignal(first)).doesNotThrowAnyException();
        var success = completedInput(TASK, 1, "original", AT);
        var recovery = new AlertStore.StateChange(1, head(failure()), head(success.apply(failure())), List.of(),
                signal(success, AlertSignal.Condition.GOOD),
                new AlertStore.EvaluationProof(null, () -> {}, new AlertStore.ValidationEvaluation(success, ORIGINAL, AT)));
        assertThatCode(() -> MongoAlertCoordinator.requireValidationSignal(recovery)).doesNotThrowAnyException();
    }

    @ParameterizedTest
    @ValueSource(strings = {"no-proof", "no-validation-proof", "different-result", "wrong-condition", "wrong-time"})
    void aFailureSignalCannotSubstituteEvidenceOrItsObservation(String damage) {
        var input = failedInput();
        var value = input.apply(null);
        var proof = new AlertStore.EvaluationProof(null, () -> {}, new AlertStore.ValidationEvaluation(input, null, null));
        var observed = signal(input, AlertSignal.Condition.BAD);
        switch (damage) {
            case "no-proof" -> proof = null;
            case "no-validation-proof" -> proof = new AlertStore.EvaluationProof(null, () -> {});
            case "different-result" -> value = value.failed("b".repeat(64), "newer", AT.plusSeconds(1), 2);
            case "wrong-condition" -> observed = signal(input, AlertSignal.Condition.GOOD);
            case "wrong-time" -> observed = new AlertSignal(observed.key(), 1, 1, "producer", 1, AT.plusNanos(1),
                    AlertSignal.Condition.BAD, AlarmSeverity.MAJOR);
            default -> throw new AssertionError(damage);
        }
        var change = new AlertStore.StateChange(0, null, head(value), List.of(), observed, proof);
        assertThatThrownBy(() -> MongoAlertCoordinator.requireValidationSignal(change))
                .isInstanceOfSatisfying(TapstateException.class, error -> {
                    assertThat(error.code()).isEqualTo(AlertError.STALE_ACTION);
                    assertThat(error.args()).containsEntry("action", "validation-evidence-mismatch");
                });
    }

    @Test
    void completedEvidenceRequiresTheOriginalFullIdentityAndCompletionTime() {
        var input = completedInput(TASK, 1, "original", AT);
        assertThat(MongoAlertCoordinator.sameValidationCompletion(SCOPE, ORIGINAL, TASK, input, AT)).isTrue();
        assertThat(MongoAlertCoordinator.sameValidationCompletion(
                new AlarmKey.Scope("installation", "foreign"), ORIGINAL, TASK, input, AT)).isFalse();
        assertThat(MongoAlertCoordinator.sameValidationCompletion(SCOPE, ORIGINAL,
                new ValidationFaultEvidence.Task("other-pipeline", TASK.taskId(), TASK.generation(), TASK.errorCode()), input, AT)).isFalse();
        assertThat(MongoAlertCoordinator.sameValidationCompletion(SCOPE, ORIGINAL,
                new ValidationFaultEvidence.Task(TASK.pipelineId(), "other-task", TASK.generation(), TASK.errorCode()), input, AT)).isFalse();
        assertThat(MongoAlertCoordinator.sameValidationCompletion(SCOPE, ORIGINAL,
                new ValidationFaultEvidence.Task(TASK.pipelineId(), TASK.taskId(), UUID.randomUUID(), TASK.errorCode()), input, AT)).isFalse();
        assertThat(MongoAlertCoordinator.sameValidationCompletion(SCOPE, ORIGINAL, TASK,
                completedInput(TASK, 2, "original", AT), AT)).isFalse();
        assertThat(MongoAlertCoordinator.sameValidationCompletion(SCOPE, ORIGINAL, TASK,
                completedInput(TASK, 1, "replacement", AT), AT)).isFalse();
        assertThat(MongoAlertCoordinator.sameValidationCompletion(SCOPE, ORIGINAL, TASK, input, AT.plusNanos(1))).isFalse();
        var run = ORIGINAL.run();
        var incremental = new Start(ORIGINAL.task(), ORIGINAL.configurationRevision(), ORIGINAL.sequence(), ORIGINAL.commandId(),
                new ValidationRunIdentity(run.owner(), run.taskId(), run.runId(), ValidationMode.INCREMENTAL,
                        run.specHash(), run.keyMappingRevision(), run.comparisonRulesVersion()));
        assertThat(MongoAlertCoordinator.sameValidationCompletion(SCOPE, incremental, TASK, input, AT)).isFalse();
    }

    @Test
    void firstEventAdmissionRecordsEachOriginalIdentityOnce() {
        var fixture = new EventFixture();
        var identities = new HashSet<AlertIntent.Identity>();
        MongoAlertCoordinator.requireValidationEvent(ORIGINAL, AT, fixture.item, identities);
        assertThat(identities).containsExactly(fixture.frozen.identity());
        assertThatThrownBy(() -> MongoAlertCoordinator.requireValidationEvent(ORIGINAL, AT, fixture.item, identities))
                .isInstanceOfSatisfying(TapstateException.class, error ->
                        assertThat(error.args()).containsEntry("action", "validation-event-original"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"no-event", "other-key", "other-time", "other-generation",
            "other-pipeline", "other-task", "other-run", "already-attempted"})
    void anEventCannotBeReboundToAnotherRunOrAlreadyAttemptedDelivery(String damage) {
        var fixture = new EventFixture();
        String key = MongoValidationSuccessHandoffStore.key(ORIGINAL);
        Instant completedAt = AT;
        UUID generation = TASK.generation();
        var fields = new java.util.HashMap<>(Map.of("pipelineId", TASK.pipelineId(), "taskId", TASK.taskId(), "runId", "original"));
        switch (damage) {
            case "no-event" -> { }
            case "other-key" -> key = "f".repeat(64);
            case "other-time" -> completedAt = AT.plusNanos(1);
            case "other-generation" -> generation = UUID.randomUUID();
            case "other-pipeline" -> fields.put("pipelineId", "other");
            case "other-task" -> fields.put("taskId", "other");
            case "other-run" -> fields.put("runId", "other");
            case "already-attempted" -> when(fixture.state.attemptsConsumed()).thenReturn(1);
            default -> throw new AssertionError(damage);
        }
        var event = damage.equals("no-event") ? null : new AlertIntent.ValidationSuccess(key, completedAt,
                new AlertIntent.BusinessFields(BuiltinAlarmTypes.VALIDATION_SUCCEEDED, fields), generation);
        when(fixture.frozen.validationSuccess()).thenReturn(event);
        var identities = new HashSet<AlertIntent.Identity>();
        assertThatThrownBy(() -> MongoAlertCoordinator.requireValidationEvent(ORIGINAL, AT, fixture.item, identities))
                .isInstanceOf(TapstateException.class);
        assertThat(identities).isEmpty();
    }

    private static ValidationFaultEvidence failure() {
        return failedInput().apply(null);
    }

    private static AlertInput.Validation failedInput() {
        return new AlertInput.Validation(AT, TASK, "a".repeat(64), null, AT, 1, false);
    }

    private static AlertInput.Validation completedInput(ValidationFaultEvidence.Task task, long sequence, String run, Instant at) {
        return new AlertInput.Validation(AT, task, null, run, at, sequence, true);
    }

    private static AlertStateRecord.Head head(ValidationFaultEvidence evidence) {
        var key = new AlarmKey(SCOPE, evidence.task().resource(), BuiltinAlarmTypes.VALIDATION_FAILED, "rule");
        var rule = new AlertRule(key, 1, 1, "producer", Duration.ZERO, Duration.ZERO, Duration.ofSeconds(30), Duration.ofSeconds(5));
        return new AlertStateRecord.Head(AlertSnapshot.initial(rule), AlertChannelPolicy.Deployment.ON_PREM,
                AlertOwnership.unclaimed(), null, false, null, null, null, evidence);
    }

    private static AlertSignal signal(AlertInput.Validation input, AlertSignal.Condition condition) {
        var key = new AlarmKey(SCOPE, input.task().resource(), BuiltinAlarmTypes.VALIDATION_FAILED, "rule");
        return new AlertSignal(key, 1, 1, "producer", 1, input.observedAt(), condition, AlarmSeverity.MAJOR);
    }

    private static final class EventFixture {
        final AlertIntent.Frozen frozen = mock(AlertIntent.Frozen.class);
        final AlertIntent.State state = mock(AlertIntent.State.class);
        final AlertIntent.Record item = mock(AlertIntent.Record.class);

        EventFixture() {
            when(item.frozen()).thenReturn(frozen);
            when(item.state()).thenReturn(state);
            when(frozen.validationSuccess()).thenReturn(new AlertIntent.ValidationSuccess(
                    MongoValidationSuccessHandoffStore.key(ORIGINAL), AT,
                    new AlertIntent.BusinessFields(BuiltinAlarmTypes.VALIDATION_SUCCEEDED,
                            Map.of("pipelineId", TASK.pipelineId(), "taskId", TASK.taskId(), "runId", "original")), TASK.generation()));
            when(frozen.identity()).thenReturn(AlertDeliveryFixtures.business().frozen().identity());
        }
    }
}
