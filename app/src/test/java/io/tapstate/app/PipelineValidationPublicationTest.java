package io.tapstate.app;

import io.tapstate.core.alerting.AlertChannelPolicy;
import io.tapstate.core.alerting.AlertConfiguration;
import io.tapstate.core.alerting.AlertInput;
import io.tapstate.core.alerting.AlertSnapshot;
import io.tapstate.core.alerting.BuiltinAlarmTypes;
import io.tapstate.core.alerting.ValidationFaultEvidence;
import io.tapstate.core.validation.ValidationError;
import io.tapstate.core.validation.ValidationMode;
import io.tapstate.spi.store.AlertStore;
import io.tapstate.spi.store.ValidationReportAdmission;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/** The production in-process feed dispatches local validation inputs through its real evaluator. */
class PipelineValidationPublicationTest {
    private static final Instant AT = AlertEvaluationHostTest.T;
    private static final String CODE = ValidationError.READ_FAILED.code();
    private final PipelineAlertRuntimeTest fixture = new PipelineAlertRuntimeTest();
    private final NativeValidationAlertFacts facts = mock(NativeValidationAlertFacts.class);
    private final ValidationReportAdmission.Task task = new ValidationReportAdmission.Task("cluster", "flow", "task", UUID.randomUUID());

    @Test void boundedTurnsPublishEveryOriginalWithoutReplacingTheFirstFaultIdentity() {
        var definition = definition(true);
        when(fixture.fixture.store.evaluationRules(any(), anyInt()))
                .thenReturn(new AlertStore.DefinitionPage(List.of(definition), null));
        when(facts.snapshot()).thenReturn(new NativeValidationAlertFacts.Snapshot(List.of(), true));
        try (var runtime = fixture.runtime()) {
            runtime.validationFacts(facts, ignored -> { throw new AssertionError("No success completion"); }, null);
            runtime.tick();
            drained(runtime);
            var failures = IntStream.range(0, 10).mapToObj(this::failure).toList();
            when(facts.snapshot()).thenReturn(new NativeValidationAlertFacts.Snapshot(failures, true));
            ReflectionTestUtils.invokeMethod(runtime, "publishValidationFailures");
            drained(runtime);
            assertThat(fixture.rows).hasSize(8);
            var first = fixture.rows.values().stream().map(AlertStore.Stored::value)
                    .filter(head -> head.validationFault().task().taskId().equals("task-0")).findFirst().orElseThrow();
            assertThat(first.validationFault().occurrences()).hasSize(1);
            assertThat(first.episode().businessFields().values()).containsEntry("runId", "failed-0");
            var originalEpisode = first.snapshot().episodeSequence();
            ReflectionTestUtils.invokeMethod(runtime, "publishValidationFailures");
            drained(runtime);
            assertThat(fixture.rows).hasSize(10);
            var all = fixture.rows.get(first.snapshot().rule().key()).value();
            assertThat(all.validationFault().occurrences()).hasSize(1);
            assertThat(all.snapshot().episodeSequence()).isEqualTo(originalEpisode);
            assertThat(all.snapshot().status()).isEqualTo(AlertSnapshot.Status.FIRING);
            assertThat(all.episode().businessFields()).isEqualTo(first.episode().businessFields());
        }
    }

    @Test void aTypedDirectFailureUsesTheSameResourceDispatchAndOriginalProof() {
        when(fixture.fixture.store.evaluationRules(any(), anyInt()))
                .thenReturn(new AlertStore.DefinitionPage(List.of(definition(true)), null));
        try (var runtime = fixture.runtime()) {
            runtime.tick();
            drained(runtime);
            var selected = new ValidationFaultEvidence.Task("flow", "task", task.generation(), CODE);
            var input = new AlertInput.Validation(AT, selected, "a".repeat(64), null, AT.minusSeconds(30), 2, false);
            runtime.validationInput(input, null, null);
            drained(runtime);
            assertThat(fixture.rows).hasSize(1);
            var stored = fixture.rows.values().iterator().next().value();
            assertThat(stored.validationFault().firstOccurredAt()).isEqualTo(input.originalAt());
            assertThat(stored.validationFault().firstRunId()).isNull();
            assertThat(stored.snapshot().rule().key().resource()).isEqualTo(selected.resource());
        }
    }

    @Test void aDisabledValidationRuleDoesNotConsumeAnOriginalFailure() {
        when(fixture.fixture.store.evaluationRules(any(), anyInt()))
                .thenReturn(new AlertStore.DefinitionPage(List.of(definition(false)), null));
        when(facts.snapshot()).thenReturn(new NativeValidationAlertFacts.Snapshot(List.of(failure(0)), true));
        try (var runtime = fixture.runtime()) {
            runtime.validationFacts(facts, ignored -> { throw new AssertionError("No success completion"); }, null);
            runtime.tick();
            drained(runtime);
            assertThat(fixture.rows).isEmpty();
        }
    }

    @Test void closedDispatchCannotReadStateOrCreateNewPublicationWork() {
        var runtime = fixture.runtime();
        runtime.close();
        clearInvocations(fixture.fixture.store);
        var selected = new ValidationFaultEvidence.Task("flow", "task", task.generation(), CODE);
        runtime.validationInput(new AlertInput.Validation(AT, selected, "a".repeat(64), "run", AT, 2, false), null, null);
        assertThat(runtime.health().queuedInputs()).isZero();
        verifyNoInteractions(fixture.fixture.store);
    }

    private NativeValidationAlertFacts.Failure failure(int ordinal) {
        var selected = new ValidationReportAdmission.Task("cluster", "flow", "task-" + ordinal,
                UUID.nameUUIDFromBytes(("task-" + ordinal).getBytes(java.nio.charset.StandardCharsets.UTF_8)));
        return new NativeValidationAlertFacts.Failure(NativeValidationAlertFacts.Occurrence.command(selected,
                ValidationMode.FULL, "command-" + ordinal), NativeValidationAlertFacts.Source.ORIGINAL_RUN,
                1, "failed-" + ordinal, AT.minusSeconds(1), null, CODE, null, 3);
    }

    private AlertConfiguration.Rule definition(boolean enabled) {
        var header = AlertConfiguration.Header.create(AlertConfiguration.Identity.create(AlertConfiguration.Kind.RULE,
                AlertEvaluationHostTest.SCOPE, "validation-publication"), AlertChannelPolicy.Deployment.ON_PREM, AT, "operator");
        return new AlertConfiguration.Rule(header, "Validation failed", BuiltinAlarmTypes.VALIDATION_FAILED, 1,
                new AlertConfiguration.Resources(Set.of("validation-task"), true, Set.of()), Map.of(), null, enabled, null)
                .validated(BuiltinAlarmTypes.catalog());
    }

    private static void drained(PipelineAlertRuntime runtime) {
        await().atMost(Duration.ofSeconds(3)).until(() -> runtime.health().queuedInputs() == 0);
    }
}
