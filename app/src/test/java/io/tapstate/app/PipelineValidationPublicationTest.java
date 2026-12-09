package io.tapstate.app;

import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.core.alerting.AlertChannelPolicy;
import io.tapstate.core.alerting.AlertConfiguration;
import io.tapstate.core.alerting.AlertInput;
import io.tapstate.core.alerting.AlertSnapshot;
import io.tapstate.core.alerting.BuiltinAlarmTypes;
import io.tapstate.core.alerting.ValidationFaultEvidence;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.logging.SecretRedactor;
import io.tapstate.core.validation.ValidationError;
import io.tapstate.core.validation.ValidationMode;
import io.tapstate.spi.store.AlertStore;
import io.tapstate.spi.store.ValidationReportAdmission;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.test.util.ReflectionTestUtils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doAnswer;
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

    @ParameterizedTest
    @CsvSource({"8, 2, 30", "48, 0, 30", "48, 2, 30", "512, 2, 128"})
    void boundedPublicationTurnsCompleteTheTriggerForEveryOriginalFailure(int count, int triggerSeconds, int turns) {
        var rule = definition(true, Map.of("trigger-for", BigDecimal.valueOf(triggerSeconds)));
        when(fixture.fixture.store.evaluationRules(any(), anyInt()))
                .thenReturn(new AlertStore.DefinitionPage(List.of(rule), null));
        when(facts.snapshot()).thenReturn(new NativeValidationAlertFacts.Snapshot(List.of(), true));
        try (var runtime = fixture.runtime()) {
            runtime.validationFacts(facts, ignored -> { throw new AssertionError("No success completion"); }, null);
            runtime.tick();
            drained(runtime);
            var failures = IntStream.range(0, count).mapToObj(this::failure).toList();
            when(facts.snapshot()).thenReturn(new NativeValidationAlertFacts.Snapshot(failures, true));
            for (int second = 0; second < turns; second++) {
                fixture.fixture.now.set(AT.plusSeconds(second));
                ReflectionTestUtils.invokeMethod(runtime, "publishValidationFailures");
                drained(runtime);
            }

            assertThat(runtime.health().rejected()).isZero();
            assertThat(fixture.rows).hasSize(count);
            long firing = fixture.rows.values().stream()
                    .filter(stored -> stored.value().snapshot().status() == AlertSnapshot.Status.FIRING).count();
            assertThat(firing).as("fired original faults after %s turns", turns).isEqualTo(count);
            assertThat(fixture.rows.values()).allSatisfy(stored -> {
                var head = stored.value();
                assertThat(head.snapshot().episodeSequence()).isOne();
                assertThat(head.validationFault().occurrences()).hasSize(1);
                assertThat(head.episode().businessFields().values()).containsEntry("runId", head.validationFault().firstRunId());
                assertThat(head.episode().value().firedAt()).isEqualTo(AT.minusSeconds(1));
            });
        }
    }

    @Test void durablePublicationReleasesTheCapturedFailure() {
        var configuration = mock(MongoConfigurationDomain.class);
        when(configuration.validationFullRecoveryFloor(any(), any(), any())).thenReturn(Optional.of(3L));
        when(configuration.validationSuccessCompletions(any(), anyInt())).thenReturn(List.of());
        when(fixture.fixture.store.evaluationRules(any(), anyInt()))
                .thenReturn(new AlertStore.DefinitionPage(List.of(definition(true)), null));
        try (var captured = new NativeValidationAlertFacts(configuration, () -> {}, new SecretRedactor());
                var runtime = fixture.runtime()) {
            runtime.validationFacts(captured, ignored -> { throw new AssertionError("No success completion"); }, null);
            runtime.tick();
            drained(runtime);
            captured.schedule(task, 1, AT, "original", CODE, null);
            await().atMost(Duration.ofSeconds(3)).until(() -> captured.snapshot().failures().size() == 1);
            for (int turn = 0; turn < 2; turn++) {
                ReflectionTestUtils.invokeMethod(runtime, "publishValidationFailures");
                drained(runtime);
            }
            assertThat(fixture.rows).hasSize(1);
            assertThat(fixture.rows.values().iterator().next().value().snapshot().status()).isEqualTo(AlertSnapshot.Status.FIRING);
            assertThat(captured.snapshot().failures()).isEmpty();
        }
    }

    @Test void aPipelineCanCompleteItsStopReceiptAfterValidationFillsTheObjectBudget() {
        var pipelineRule = AlertEvaluationHostTest.definition("pipeline.failed");
        when(fixture.fixture.store.evaluationRules(any(), anyInt()))
                .thenReturn(new AlertStore.DefinitionPage(List.of(definition(true), pipelineRule), null));
        try (var runtime = fixture.runtime()) {
            runtime.tick();
            drained(runtime);
            for (int index = 0; index < PipelineAlertRuntime.MAX_OBJECTS; index++) {
                var fact = failure(index);
                var original = fact.occurrence().task();
                var resource = new ValidationFaultEvidence.Task(original.pipelineId(), original.taskId(),
                        original.generation(), CODE);
                runtime.validationInput(new AlertInput.Validation(AT, resource, "a".repeat(64), fact.runId(),
                        fact.occurredAt(), fact.firstLaterFullSequence(), false), null, null);
                drained(runtime);
            }
            assertThat(fixture.rows).hasSize(PipelineAlertRuntime.MAX_OBJECTS);

            var pass = fixture.pass("new-pipeline");
            var observation = PipelineAlertRuntimeTest.observation("new-pipeline", AT, PipelineState.STOPPED);
            var terminal = TerminalPublication.from(pass, 7, observation);
            var receipt = runtime.terminalPublished(pass, terminal, observation, null, true);
            await().atMost(Duration.ofSeconds(3)).until(() -> receipt.status() != TerminalPublication.Status.PENDING);
            assertThat(receipt.status()).isEqualTo(TerminalPublication.Status.COMPLETE);
        }
    }

    @Test void aBlockedValidationQueueCannotOccupyPipelineWorkersOrAdmission() throws Exception {
        var rule = AlertEvaluationHostTest.definition("pipeline.failed");
        when(fixture.fixture.store.evaluationRules(any(), anyInt()))
                .thenReturn(new AlertStore.DefinitionPage(List.of(definition(true), rule), null));
        var blocked = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        doAnswer(invocation -> {
            var alarm = invocation.getArgument(0, io.tapstate.core.alerting.AlarmKey.class);
            if (alarm.resource().kind().equals(ValidationFaultEvidence.RESOURCE_KIND)) {
                blocked.countDown();
                assertThat(release.await(5, TimeUnit.SECONDS)).isTrue();
            }
            return Optional.ofNullable(fixture.rows.get(alarm));
        }).when(fixture.fixture.store).state(any(), any());
        try (var runtime = fixture.runtime()) {
            runtime.tick();
            drained(runtime);
            try {
                for (int index = 0; index < PipelineAlertRuntime.QUEUE_SIZE; index++) {
                    var observed = failure(index);
                    var original = observed.occurrence().task();
                    var resource = new ValidationFaultEvidence.Task(original.pipelineId(), original.taskId(),
                            original.generation(), CODE);
                    runtime.validationInput(new AlertInput.Validation(AT, resource, "a".repeat(64), observed.runId(),
                            observed.occurredAt(), observed.firstLaterFullSequence(), false), null, null);
                }
                assertThat(blocked.await(2, TimeUnit.SECONDS)).isTrue();
                var pass = fixture.pass("independent-pipeline");
                var observation = PipelineAlertRuntimeTest.observation("independent-pipeline", AT, PipelineState.STOPPED);
                var receipt = runtime.terminalPublished(pass, TerminalPublication.from(pass, 7, observation), observation, null, true);
                await().atMost(Duration.ofSeconds(2)).until(() -> receipt.status() != TerminalPublication.Status.PENDING);
                assertThat(receipt.status()).isEqualTo(TerminalPublication.Status.COMPLETE);
            } finally {
                release.countDown();
            }
            drained(runtime);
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
        return definition(enabled, Map.of());
    }

    private AlertConfiguration.Rule definition(boolean enabled, Map<String, BigDecimal> parameters) {
        var header = AlertConfiguration.Header.create(AlertConfiguration.Identity.create(AlertConfiguration.Kind.RULE,
                AlertEvaluationHostTest.SCOPE, "validation-publication"), AlertChannelPolicy.Deployment.ON_PREM, AT, "operator");
        return new AlertConfiguration.Rule(header, "Validation failed", BuiltinAlarmTypes.VALIDATION_FAILED, 1,
                new AlertConfiguration.Resources(Set.of("validation-task"), true, Set.of()), parameters, null, enabled, null)
                .validated(BuiltinAlarmTypes.catalog());
    }

    private static void drained(PipelineAlertRuntime runtime) {
        await().pollInterval(Duration.ofMillis(1)).atMost(Duration.ofSeconds(3)).until(() -> runtime.health().queuedInputs() == 0);
    }
}
