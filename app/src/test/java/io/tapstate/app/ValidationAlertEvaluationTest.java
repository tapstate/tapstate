package io.tapstate.app;

import io.tapstate.core.alerting.AlarmDiagnostics;
import io.tapstate.core.alerting.AlarmKey;
import io.tapstate.core.alerting.AlertChannelPolicy;
import io.tapstate.core.alerting.AlertConfiguration;
import io.tapstate.core.alerting.AlertInput;
import io.tapstate.core.alerting.AlertSignal;
import io.tapstate.core.alerting.AlertSnapshot;
import io.tapstate.core.alerting.BuiltinAlarmTypes;
import io.tapstate.core.alerting.ValidationFaultEvidence;
import io.tapstate.core.validation.ValidationError;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;

/** The real evaluator uses a local state port to decide validation episodes and safe business fields. */
class ValidationAlertEvaluationTest {
    private static final Instant AT = AlertEvaluationHostTest.T;
    private static final String CODE = ValidationError.READ_FAILED.code();
    private final AlertEvaluationHostTest fixture = new AlertEvaluationHostTest();
    private final ValidationFaultEvidence.Task task = new ValidationFaultEvidence.Task("flow", "task", UUID.randomUUID(), CODE);

    @Test void aSchedulingFaultKeepsItsOriginalTimeAndOmitsAnUnallocatedRun() {
        var binding = binding(BuiltinAlarmTypes.VALIDATION_FAILED, task.resource(), Map.of());
        var failure = failure(task, "a".repeat(64), null, AT.minusSeconds(90), 3);
        assertThat(fixture.host.accept(binding, 0, failure)).isEqualTo(AlertEvaluationHost.Result.ACCEPTED);
        var retained = fixture.rows.get(binding.key()).value();
        assertThat(retained.snapshot().episode().firedAt()).isEqualTo(failure.originalAt());
        assertThat(retained.episode().businessFields().values()).containsExactlyInAnyOrderEntriesOf(
                Map.of("pipelineId", "flow", "taskId", "task", "errorCode", CODE));
        assertThat(fixture.commits.getFirst().state().transitions())
                .filteredOn(transition -> transition.value().kind() == io.tapstate.core.alerting.AlertUpdate.Kind.FIRING).singleElement()
                .satisfies(transition -> assertThat(transition.value().at()).isEqualTo(failure.originalAt()));
        assertThat(fixture.host.accept(binding, 1, failure)).isEqualTo(AlertEvaluationHost.Result.IGNORED);
        assertThat(fixture.commits).hasSize(1);
    }

    @Test void aRuntimeFailureKeepsItsRunWhileLaterObservationsCannotRewriteTheFirstFields() {
        var binding = binding(BuiltinAlarmTypes.VALIDATION_FAILED, task.resource(), Map.of());
        assertThat(fixture.host.accept(binding, 0, failure(task, "a".repeat(64), "first-run", AT.minusSeconds(1), 2)))
                .isEqualTo(AlertEvaluationHost.Result.ACCEPTED);
        fixture.now.set(AT.plusSeconds(1));
        var later = new AlertInput.Validation(fixture.now.get(), task, "b".repeat(64), "later-run", AT, 5, false);
        assertThat(fixture.host.accept(binding, 1, later)).isEqualTo(AlertEvaluationHost.Result.ACCEPTED);
        var head = fixture.rows.get(binding.key()).value();
        assertThat(head.episode().businessFields().values()).containsEntry("runId", "first-run");
        assertThat(head.validationFault().occurrences()).containsExactlyInAnyOrder("a".repeat(64), "b".repeat(64));
        assertThat(head.validationFault().recoveryFloor()).isEqualTo(5);
    }

    @Test void anEarlierCompletedFullCannotResolveARecentIndependentFailure() {
        var binding = binding(BuiltinAlarmTypes.VALIDATION_FAILED, task.resource(), Map.of());
        fixture.host.accept(binding, 0, failure(task, "a".repeat(64), "failed", AT, 5));
        fixture.now.set(AT.plusSeconds(1));
        var early = new AlertInput.Validation(fixture.now.get(), task, null, "older-full", fixture.now.get(), 4, true);
        assertThat(fixture.host.accept(binding, 1, early)).isEqualTo(AlertEvaluationHost.Result.IGNORED);
        var later = new AlertInput.Validation(fixture.now.get(), task, null, "later-full", fixture.now.get(), 5, true);
        assertThat(fixture.host.accept(binding, 2, later)).isEqualTo(AlertEvaluationHost.Result.ACCEPTED);
        assertThat(fixture.rows.get(binding.key()).value().snapshot().status()).isEqualTo(AlertSnapshot.Status.RESOLVED);
        assertThat(fixture.host.accept(binding, 3, later)).isEqualTo(AlertEvaluationHost.Result.IGNORED);
    }

    @Test void successWithoutAPreviousFailureCreatesNoFaultOrRecovery() {
        var binding = binding(BuiltinAlarmTypes.VALIDATION_FAILED, task.resource(), Map.of());
        var success = new AlertInput.Validation(AT, task, null, "first-full", AT, 1, true);
        assertThat(fixture.host.accept(binding, 0, success)).isEqualTo(AlertEvaluationHost.Result.IGNORED);
        assertThat(fixture.rows).isEmpty();
        assertThat(fixture.commits).isEmpty();
    }

    @Test void validationEvidenceCannotBeAppliedToAnotherResourceOrType() {
        var wrongResource = binding(BuiltinAlarmTypes.VALIDATION_FAILED,
                new AlarmKey.Resource("validation-task", "different", "generation"), Map.of());
        assertThat(fixture.host.accept(wrongResource, 0, failure(task, "a".repeat(64), "run", AT, 2)))
                .isEqualTo(AlertEvaluationHost.Result.IGNORED);
        var pipeline = binding("pipeline.failed", new AlarmKey.Resource("pipeline", "flow", "generation"), Map.of());
        assertThat(fixture.host.accept(pipeline, 0, failure(task, "a".repeat(64), "run", AT, 2)))
                .isEqualTo(AlertEvaluationHost.Result.IGNORED);
        assertThat(fixture.rows).isEmpty();
    }

    @Test void aFutureProducerTimeCannotMoveTheAuthoritativeEpisodeIntoTheFuture() {
        var binding = binding(BuiltinAlarmTypes.VALIDATION_FAILED, task.resource(), Map.of());
        assertThat(fixture.host.accept(binding, 0, failure(task, "a".repeat(64), "run", AT.plusSeconds(60), 2)))
                .isEqualTo(AlertEvaluationHost.Result.ACCEPTED);
        assertThat(fixture.rows.get(binding.key()).value().episode().value().firedAt()).isEqualTo(AT);
    }

    @Test void pendingFaultDelayDoesNotInventAnEpisodeBeforeItIsFiring() {
        var binding = binding(BuiltinAlarmTypes.VALIDATION_FAILED, task.resource(), Map.of("trigger-for", BigDecimal.TEN));
        assertThat(fixture.host.accept(binding, 0, failure(task, "a".repeat(64), "run", AT.minusSeconds(2), 2)))
                .isEqualTo(AlertEvaluationHost.Result.ACCEPTED);
        var head = fixture.rows.get(binding.key()).value();
        assertThat(head.snapshot().status()).isEqualTo(AlertSnapshot.Status.PENDING);
        assertThat(head.episode()).isNull();
        assertThat(head.validationFault().firstOccurredAt()).isEqualTo(AT.minusSeconds(2));
    }

    @Test void theSameRetainedFailureAdvancesTheTriggerWindowExactlyOnce() {
        var binding = binding(BuiltinAlarmTypes.VALIDATION_FAILED, task.resource(), Map.of("trigger-for", BigDecimal.valueOf(2)));
        String occurrence = "a".repeat(64);
        var originalAt = AT.minusSeconds(1);
        for (int second = 0; second <= 4; second++) {
            var now = AT.plusSeconds(second);
            fixture.now.set(now);
            fixture.host.accept(binding, second, new AlertInput.Validation(now, task, occurrence, "original-run", originalAt, 2, false));
        }
        var head = fixture.rows.get(binding.key()).value();
        assertThat(head.snapshot().status()).isEqualTo(AlertSnapshot.Status.FIRING);
        assertThat(head.snapshot().episodeSequence()).isOne();
        assertThat(head.validationFault().occurrences()).containsExactly(occurrence);
        assertThat(head.episode().businessFields().values()).containsEntry("runId", "original-run");
    }

    @ParameterizedTest
    @ValueSource(strings = {"out-of-memory", "node-session-lost", "unexpected-stop"})
    void engineBusinessFieldsCarryOnlyAConfirmedProductReason(String reason) {
        var resource = new AlarmKey.Resource("cluster-node", "node", "boot");
        var binding = binding(BuiltinAlarmTypes.ENGINE_UNAVAILABLE, resource, Map.of());
        var input = new AlertInput.Conditions(AT, AlertSignal.Condition.BAD,
                new AlarmDiagnostics.SafeTrace(reason, 1, false, false));
        assertThat(fixture.host.accept(binding, 0, input)).isEqualTo(AlertEvaluationHost.Result.ACCEPTED);
        assertThat(fixture.rows.get(binding.key()).value().episode().businessFields().values())
                .containsExactlyInAnyOrderEntriesOf(Map.of("nodeId", "node", "reason", reason));
    }

    @Test void unrecognizedEngineTraceCannotBecomeAnExternalReasonField() {
        var resource = new AlarmKey.Resource("cluster-node", "node", "boot");
        var binding = binding(BuiltinAlarmTypes.ENGINE_UNAVAILABLE, resource, Map.of());
        fixture.host.accept(binding, 0, new AlertInput.Conditions(AT, AlertSignal.Condition.BAD,
                new AlarmDiagnostics.SafeTrace("implementation-detail", 1, false, false)));
        assertThat(fixture.rows.get(binding.key()).value().episode().businessFields()).isNull();
    }

    @Test void missingEngineDiagnosticsCannotInventACause() {
        var resource = new AlarmKey.Resource("cluster-node", "node", "boot");
        var binding = binding(BuiltinAlarmTypes.ENGINE_UNAVAILABLE, resource, Map.of());
        fixture.host.accept(binding, 0, new AlertInput.Conditions(AT, AlertSignal.Condition.BAD, null));
        assertThat(fixture.rows.get(binding.key()).value().episode().businessFields()).isNull();
    }

    private AlertInput.Validation failure(ValidationFaultEvidence.Task selected, String occurrence,
            String run, Instant originalAt, long recoveryFloor) {
        return new AlertInput.Validation(AT, selected, occurrence, run, originalAt, recoveryFloor, false);
    }

    private AlertEvaluationHost.Binding binding(String type, AlarmKey.Resource resource, Map<String, BigDecimal> parameters) {
        var header = AlertConfiguration.Header.create(AlertConfiguration.Identity.create(AlertConfiguration.Kind.RULE,
                AlertEvaluationHostTest.SCOPE, "validation-evaluation"), AlertChannelPolicy.Deployment.ON_PREM, AT, "operator");
        var rule = new AlertConfiguration.Rule(header, "Rule", type, 1,
                new AlertConfiguration.Resources(Set.of(resource.kind()), true, Set.of()), parameters, null, true, null)
                .validated(BuiltinAlarmTypes.catalog());
        return new AlertEvaluationHost.Binding(rule, resource, "original-producer", 0, () -> {});
    }
}
