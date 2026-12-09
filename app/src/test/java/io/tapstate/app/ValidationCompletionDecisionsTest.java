package io.tapstate.app;

import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.core.alerting.AlarmKey;
import io.tapstate.core.alerting.AlertChannelPolicy;
import io.tapstate.core.alerting.AlertConfiguration;
import io.tapstate.core.alerting.AlertError;
import io.tapstate.core.alerting.AlertInput;
import io.tapstate.core.alerting.AlertIntent;
import io.tapstate.core.alerting.AlertRetentionPolicy;
import io.tapstate.core.alerting.AlertSnapshot;
import io.tapstate.core.alerting.AlertStateRecord;
import io.tapstate.core.alerting.BuiltinAlarmTypes;
import io.tapstate.core.alerting.ValidationFaultEvidence;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.validation.ValidationError;
import io.tapstate.core.validation.ValidationMode;
import io.tapstate.core.validation.ValidationOwner;
import io.tapstate.core.validation.ValidationRunIdentity;
import io.tapstate.spi.store.AlertStore;
import io.tapstate.spi.store.PipelineIntentStore;
import io.tapstate.spi.store.StorageSetupScope;
import io.tapstate.spi.store.ValidationReportAdmission;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import java.lang.reflect.Constructor;
import org.springframework.test.util.ReflectionTestUtils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/** Local handoff decisions use immutable planning inputs and controlled persistence outcomes. */
class ValidationCompletionDecisionsTest {
    private static final Instant AT = Instant.parse("2026-12-05T00:00:00Z");
    private static final String CODE = ValidationError.READ_FAILED.code();

    @Test void aMissingHandoffDoesNotInventDeliveryOrReclaim() {
        try (var f = new Fixture()) {
            f.progress();
            verify(f.store, never()).freezeValidationHandoff(any(), any(), any(Function.class));
            verifyNoInteractions(f.reclaim);
        }
    }

    @Test void completedAdmissionReclaimsTheOriginalWithoutPlanningAgain() {
        try (var f = new Fixture()) {
            f.status(new AlertStore.ValidationHandoff(true, false, null, true));
            f.progress();
            verify(f.reclaim).accept(f.completion);
            verify(f.store, never()).advanceValidationDeliveries(any(), any());
            verify(f.store, never()).freezeValidationHandoff(any(), any(), any(Function.class));
        }
    }

    @Test void pendingDeliveriesAdvanceOnlyUnderTheirOriginalRunAndTime() {
        try (var f = new Fixture()) {
            f.status(new AlertStore.ValidationHandoff(true, true, null, false));
            f.progress();
            verify(f.store).advanceValidationDeliveries(f.original, AT);
            verifyNoInteractions(f.reclaim);
        }
    }

    @Test void failedDeliveryAdmissionIsRecordedWithoutClaimingCompletion() {
        try (var f = new Fixture()) {
            f.status(new AlertStore.ValidationHandoff(true, true, null, false));
            doThrow(unavailable()).when(f.store).advanceValidationDeliveries(f.original, AT);
            f.progress();
            assertThat(f.runtime.health().degraded()).isTrue();
            assertThat(f.runtime.health().parameters()).containsEntry("reason", "validation-success-admission");
            verifyNoInteractions(f.reclaim);
        }
    }

    @ParameterizedTest
    @ValueSource(longs = {3, 5})
    void onlyAnEligiblePendingFailureNeedsCompleteLocalEvidenceBeforeFreezing(long recoveryFloor) {
        try (var f = new Fixture()) {
            var taskKey = new ValidationFaultEvidence.Task(f.task.pipelineId(), f.task.taskId(), f.task.generation(), CODE);
            var pending = f.head(taskKey, Set.of("a".repeat(64)), recoveryFloor, 0);
            when(pending.snapshot().status()).thenReturn(AlertSnapshot.Status.PENDING);
            when(pending.snapshot().enabled()).thenReturn(true);
            when(f.facts.snapshot()).thenReturn(new NativeValidationAlertFacts.Snapshot(List.of(), true, Set.of(f.task)));
            f.status(new AlertStore.ValidationHandoff(false, false, null, false));
            f.freezeAgainst(f.view(List.of(f.rule), List.of(new AlertStore.Stored<>(1, pending)), false));
            f.progress();

            if (recoveryFloor <= f.original.sequence()) assertThat(f.frozen.get()).isEmpty();
            else assertThat(f.frozen.get()).hasValueSatisfying(targets -> assertThat(targets.recovery()).isEmpty());
            verifyNoInteractions(f.reclaim);
        }
    }

    @Test void aRejectedFreezeDoesNotAdvanceOrReleaseTheOriginal() {
        try (var f = new Fixture()) {
            f.status(new AlertStore.ValidationHandoff(false, false, null, false));
            when(f.store.freezeValidationHandoff(eq(f.original), eq(AT), any(Function.class))).thenReturn(false);
            f.progress();
            verify(f.store, never()).advanceValidationDeliveries(any(), any());
            verifyNoInteractions(f.reclaim);
        }
    }

    @Test void aFreezeLostToConcurrentRemovalStopsAtTheMissingOriginal() {
        try (var f = new Fixture()) {
            when(f.store.validationHandoff(f.original, AT)).thenReturn(
                    Optional.of(new AlertStore.ValidationHandoff(false, false, null, false)), Optional.empty());
            when(f.store.freezeValidationHandoff(eq(f.original), eq(AT), any(Function.class))).thenReturn(true);
            f.progress();
            verify(f.store, never()).advanceValidationDeliveries(any(), any());
            verifyNoInteractions(f.reclaim);
        }
    }

    @Test void isolatedPlanningEvidenceCannotFreezeSuccess() {
        try (var f = new Fixture()) {
            f.status(new AlertStore.ValidationHandoff(false, false, null, false));
            f.freezeAgainst(f.view(List.of(), List.of(), true));
            assertThatThrownBy(f::progress).isInstanceOfSatisfying(TapstateException.class,
                    error -> assertThat(error.args()).containsEntry("reason", "validation-incomplete-planning-snapshot"));
        }
    }

    @Test void aFailureStillMissingFromItsMatchingRuleDefersSuccessAdmission() {
        try (var f = new Fixture()) {
            f.status(new AlertStore.ValidationHandoff(false, false, null, false));
            f.failures(List.of(f.failure(f.task, "original-command")));
            f.freezeAgainst(f.view(List.of(f.rule), List.of(), false));
            f.progress();
            assertThat(f.frozen.get()).isEmpty();
            verifyNoInteractions(f.reclaim);
        }
    }

    @Test void anUnrelatedTaskOrDisabledFaultRuleDoesNotDeferTheSuccess() {
        try (var f = new Fixture()) {
            f.status(new AlertStore.ValidationHandoff(false, false, null, false));
            var otherTask = new ValidationReportAdmission.Task("cluster", "flow", "other", UUID.randomUUID());
            f.failures(List.of(f.failure(otherTask, "other-command")));
            f.freezeAgainst(f.view(List.of(f.rule), List.of(), false));
            f.progress();
            assertThat(f.frozen.get()).hasValueSatisfying(targets -> {
                assertThat(targets.deliveries()).isEmpty();
                assertThat(targets.recovery()).isEmpty();
            });
            f.failures(List.of(f.failure(f.task, "original-command")));
            when(f.rule.enabled()).thenReturn(false);
            f.progress();
            assertThat(f.frozen.get()).isPresent();
        }
    }

    @Test void acknowledgedOriginalFailureCanFreezeTheEligibleRecoveryRound() {
        try (var f = new Fixture()) {
            var failure = f.failure(f.task, "original-command");
            var input = f.input(failure);
            var head = f.head(input.task(), Set.of(input.occurrence()), 1, 0);
            f.failures(List.of(failure));
            f.status(new AlertStore.ValidationHandoff(false, false, null, false));
            f.freezeAgainst(f.view(List.of(f.rule), List.of(new AlertStore.Stored<>(1, head)), false));
            f.progress();
            assertThat(f.frozen.get()).hasValueSatisfying(targets -> assertThat(targets.recovery())
                    .containsExactly(new AlertStore.ValidationRecovery(head.snapshot().rule().key(), 1)));
        }
    }

    @Test void aRecoveredOccurrenceDoesNotNeedToBeReinsertedBeforeSuccessCanFreeze() {
        try (var f = new Fixture()) {
            var failure = f.failure(f.task, "original-command");
            var input = f.input(failure);
            var head = f.head(input.task(), Set.of("a".repeat(64)), 1, 4);
            f.failures(List.of(failure));
            f.status(new AlertStore.ValidationHandoff(false, false, null, false));
            f.freezeAgainst(f.view(List.of(f.rule), List.of(new AlertStore.Stored<>(1, head)), false));
            f.progress();
            assertThat(f.frozen.get()).isPresent();
        }
    }

    @Test void staleOrDifferentGenerationHeadsCannotBeSelectedForRecovery() {
        try (var f = new Fixture()) {
            f.status(new AlertStore.ValidationHandoff(false, false, null, false));
            var other = new ValidationFaultEvidence.Task("flow", "task", UUID.randomUUID(), CODE);
            var generation = f.head(other, Set.of("a".repeat(64)), 1, 0);
            var same = f.head(new ValidationFaultEvidence.Task("flow", "task", f.task.generation(), CODE), Set.of("b".repeat(64)), 1, 0);
            when(same.snapshot().status()).thenReturn(AlertSnapshot.Status.RESOLVED);
            f.freezeAgainst(f.view(List.of(f.rule), List.of(new AlertStore.Stored<>(1, generation), new AlertStore.Stored<>(1, same)), false));
            f.progress();
            assertThat(f.frozen.get()).hasValueSatisfying(targets -> assertThat(targets.recovery()).isEmpty());
        }
    }

    @Test void anIncompleteFactSetCannotApplyAFrozenRecovery() {
        try (var f = new Fixture()) {
            var target = new AlertStore.ValidationRecovery(f.key(), 1);
            f.status(new AlertStore.ValidationHandoff(true, false, target, false));
            when(f.facts.snapshot()).thenReturn(new NativeValidationAlertFacts.Snapshot(List.of(), false));
            f.progress();
            verify(f.store, never()).advanceValidationRecovery(any(), any(), any());
        }
    }

    @Test void recoveryNoLongerFiringAdvancesTheCursorWithoutReevaluatingIt() {
        try (var f = new Fixture()) {
            var target = new AlertStore.ValidationRecovery(f.key(), 1);
            f.status(new AlertStore.ValidationHandoff(true, false, target, false));
            when(f.store.state(eq(target.alarm()), any())).thenReturn(Optional.empty());
            f.progress();
            verify(f.store).advanceValidationRecovery(f.original, AT, target);
            verify(f.evaluator, never()).accept(any(), anyLong(), any(), anyBoolean(), any());
        }
    }

    @Test void pageProgressKeepsACompletionCursorAndIsolatesOneUnavailableOriginal() {
        try (var f = new Fixture()) {
            when(f.facts.successes(null, 4)).thenReturn(List.of(f.completion));
            when(f.store.validationHandoff(f.original, AT)).thenThrow(unavailable());
            ReflectionTestUtils.invokeMethod(f.runtime, "progressValidationCompletions", f.services);
            assertThat(ReflectionTestUtils.getField(f.runtime, "validationCompletionCursor")).isEqualTo(f.completion.key());
            assertThat(f.runtime.health().degraded()).isTrue();
            assertThat(f.runtime.health().parameters()).containsEntry("reason", "validation-success-handoff");
            when(f.facts.successes(f.completion.key(), 4)).thenReturn(List.of());
            ReflectionTestUtils.invokeMethod(f.runtime, "progressValidationCompletions", f.services);
            assertThat(ReflectionTestUtils.getField(f.runtime, "validationCompletionCursor")).isNull();
        }
    }

    @Test void anEligibleFrozenRecoveryUsesTheOriginalRoundAndCompletionProof() throws Exception {
        try (var f = new Fixture()) {
            var target = f.recoverable();
            var binding = ArgumentCaptor.forClass(AlertEvaluationHost.Binding.class);
            var input = ArgumentCaptor.forClass(AlertInput.Validation.class);
            f.progress();
            verify(f.evaluator).accept(binding.capture(), eq(0L), input.capture(), eq(true), any());
            assertThat(input.getValue().completed()).isTrue();
            assertThat(input.getValue().sequence()).isEqualTo(f.original.sequence());
            assertThat(input.getValue().originalAt()).isEqualTo(AT);
            assertThat(input.getValue().runId()).isEqualTo(f.run.runId());
            assertThat(binding.getValue().resource()).isEqualTo(target.alarm().resource());
            binding.getValue().requireCurrent().run();
            assertThat(binding.getValue().proof().get().validation().episode()).isEqualTo(1);
            verify(f.store).advanceValidationRecovery(f.original, AT, target);
        }
    }

    @Test void aFrozenRecoveryCannotAcquireANewerEpisodeOfTheSameFault() throws Exception {
        try (var f = new Fixture()) {
            var target = f.recoverable();
            var state = f.store.state(target.alarm(), new AlertStore.ReadAccess(true, Set.of(), () -> {}));
            when(state.orElseThrow().value().snapshot().episodeSequence()).thenReturn(2L);
            f.progress();
            verify(f.evaluator, never()).accept(any(), anyLong(), any(), anyBoolean(), any());
            verify(f.store).advanceValidationRecovery(f.original, AT, target);
        }
    }

    @Test void aRecoveryGuardRechecksNewlyIncompleteFailureEvidence() throws Exception {
        try (var f = new Fixture()) {
            f.recoverable();
            var binding = ArgumentCaptor.forClass(AlertEvaluationHost.Binding.class);
            f.progress();
            verify(f.evaluator).accept(binding.capture(), eq(0L), any(), eq(true), any());
            when(f.facts.snapshot()).thenReturn(new NativeValidationAlertFacts.Snapshot(List.of(), false));
            assertThatThrownBy(binding.getValue().requireCurrent()::run).isInstanceOfSatisfying(TapstateException.class,
                    error -> assertThat(error.args()).containsEntry("reason", "validation-failure-publication-pending"));
        }
    }

    @Test void aStaleRecoveryAcceptanceCanAdvanceItsOriginalHandoff() throws Exception {
        try (var f = new Fixture()) {
            var target = f.recoverable();
            doThrow(new TapstateException(AlertError.STALE_ACTION, Map.of("reason", "changed"), null))
                    .when(f.evaluator).accept(any(), anyLong(), any(), anyBoolean(), any());
            f.progress();
            verify(f.store).advanceValidationRecovery(f.original, AT, target);
        }
    }

    @Test void aRecoveryStoreFailureLeavesTheOriginalRecoveryPending() throws Exception {
        try (var f = new Fixture()) {
            f.recoverable();
            var failure = unavailable();
            doThrow(failure).when(f.evaluator).accept(any(), anyLong(), any(), anyBoolean(), any());
            assertThatThrownBy(f::progress).isSameAs(failure);
            verify(f.store, never()).advanceValidationRecovery(any(), any(), any());
        }
    }

    @Test void removingTheOriginalRuleFinishesOnlyItsRecoveryCursor() throws Exception {
        try (var f = new Fixture()) {
            var target = f.recoverable();
            f.rules(List.of());
            f.progress();
            verify(f.evaluator, never()).accept(any(), anyLong(), any(), anyBoolean(), any());
            verify(f.store).advanceValidationRecovery(f.original, AT, target);
        }
    }

    @Test void commandAndDiscoveryInputsUseTheirOwnStableOriginalIdentities() {
        try (var f = new Fixture()) {
            var commanded = f.failure(f.task, "commanded");
            var commandInput = f.input(commanded);
            assertThat(commandInput.occurrence()).isEqualTo(ValidationFaultEvidence.digest(
                    List.of("FULL", "command", "commanded")));
            var discovery = new NativeValidationAlertFacts.Failure(
                    new NativeValidationAlertFacts.Occurrence(f.task, ValidationMode.FULL, null, 9L, CODE),
                    NativeValidationAlertFacts.Source.SCHEDULER, 9, null, AT.minusSeconds(1), null, CODE, null, 6);
            var discoveryInput = f.input(discovery);
            assertThat(discoveryInput.occurrence()).isEqualTo(ValidationFaultEvidence.digest(
                    List.of("FULL", "discovery", "9", CODE)));
            assertThat(discoveryInput.runId()).isNull();
            assertThat(discoveryInput.sequence()).isEqualTo(6);
            assertThat(discoveryInput.originalAt()).isEqualTo(AT.minusSeconds(1));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"retired", "no-binding", "no-fault", "resolved", "pipeline", "task", "generation",
            "floor", "exhausted", "rule-identity", "rule-revision", "rule-match", "rule-absent"})
    void planningCannotRecoverAnIneligibleRetainedHead(String reason) {
        try (var f = new Fixture()) {
            var selected = new ValidationFaultEvidence.Task(reason.equals("pipeline") ? "other-flow" : "flow",
                    reason.equals("task") ? "other-task" : "task",
                    reason.equals("generation") ? UUID.randomUUID() : f.task.generation(), CODE);
            var head = f.head(selected, Set.of("a".repeat(64)), reason.equals("floor") ? 5 : 1, 0);
            switch (reason) {
                case "retired" -> {
                    when(head.retiredAt()).thenReturn(AT);
                    when(head.snapshot().status()).thenReturn(AlertSnapshot.Status.RESOLVED);
                }
                case "no-binding" -> when(head.binding()).thenReturn(null);
                case "no-fault" -> when(head.validationFault()).thenReturn(null);
                case "resolved" -> when(head.snapshot().status()).thenReturn(AlertSnapshot.Status.RESOLVED);
                case "exhausted" -> when(head.validationFault()).thenReturn(new ValidationFaultEvidence(selected,
                        Set.of("a".repeat(64)), 1, 0, "failed", AT.minusSeconds(1), true));
                case "rule-identity" -> {
                    var foreign = AlertConfiguration.Identity.create(AlertConfiguration.Kind.RULE, f.scope, "other-rule");
                    when(head.binding().ruleIdentity()).thenReturn(foreign);
                }
                case "rule-revision" -> when(f.rule.evaluationRevision()).thenReturn(2L);
                case "rule-match" -> when(f.rule.matches(any())).thenReturn(false);
                default -> { }
            }
            f.status(new AlertStore.ValidationHandoff(false, false, null, false));
            f.freezeAgainst(f.view(reason.equals("rule-absent") ? List.of() : List.of(f.rule),
                    List.of(new AlertStore.Stored<>(1, head)), false));
            f.progress();
            assertThat(f.frozen.get()).hasValueSatisfying(targets -> assertThat(targets.recovery()).isEmpty());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"no-binding", "rule-identity", "rule-revision", "no-fault", "task", "occurrence"})
    void unrelatedRetainedEvidenceCannotAcknowledgeAnUnpublishedFailure(String reason) {
        try (var f = new Fixture()) {
            var failure = f.failure(f.task, "unpublished-original");
            var input = f.input(failure);
            var selected = reason.equals("task") ? new ValidationFaultEvidence.Task("other-flow", "task", f.task.generation(), CODE)
                    : input.task();
            var head = f.head(selected, Set.of(reason.equals("occurrence") ? "b".repeat(64) : input.occurrence()), 1, 0);
            switch (reason) {
                case "no-binding" -> when(head.binding()).thenReturn(null);
                case "rule-identity" -> {
                    var foreign = AlertConfiguration.Identity.create(AlertConfiguration.Kind.RULE, f.scope, "other-rule");
                    when(head.binding().ruleIdentity()).thenReturn(foreign);
                }
                case "rule-revision" -> when(head.binding().evaluation().revision()).thenReturn(2L);
                case "no-fault" -> when(head.validationFault()).thenReturn(null);
                default -> { }
            }
            f.failures(List.of(failure));
            f.status(new AlertStore.ValidationHandoff(false, false, null, false));
            f.freezeAgainst(f.view(List.of(f.rule), List.of(new AlertStore.Stored<>(1, head)), false));
            f.progress();
            assertThat(f.frozen.get()).isEmpty();
        }
    }

    private static TapstateException unavailable() {
        return new TapstateException(ValidationError.READ_FAILED, Map.of("table", "orders"), null);
    }

    private static final class Fixture implements AutoCloseable {
        final AlarmKey.Scope scope = new AlarmKey.Scope("installation", "cluster");
        final ValidationReportAdmission.Task task = new ValidationReportAdmission.Task("cluster", "flow", "task", UUID.randomUUID());
        final ValidationOwner owner = new ValidationOwner("cluster", "flow", "node", "boot", 1, 1, 1);
        final ValidationRunIdentity run = new ValidationRunIdentity(owner, "task", "complete", ValidationMode.FULL, "spec", 1, "rules");
        final ValidationReportAdmission.Start original = new ValidationReportAdmission.Start(task, 1, 4, "complete-command", run);
        final MongoConfigurationDomain.ValidationSuccessCompletion completion = new MongoConfigurationDomain.ValidationSuccessCompletion("c".repeat(64), original, AT);
        final AlertStore store = mock(AlertStore.class);
        final AlertEvaluationHost evaluator = mock(AlertEvaluationHost.class);
        final NativeValidationAlertFacts facts = mock(NativeValidationAlertFacts.class);
        @SuppressWarnings("unchecked") final Consumer<MongoConfigurationDomain.ValidationSuccessCompletion> reclaim = mock(Consumer.class);
        final PipelineAlertRuntime.Services services = new PipelineAlertRuntime.Services(store, evaluator);
        final PipelineAlertRuntime runtime = new PipelineAlertRuntime(() -> services, mock(PipelineIntentStore.class),
                (ignored, fence) -> Optional.empty(), () -> {}, Clock.fixed(AT, ZoneOffset.UTC));
        final AlertConfiguration.Rule rule = mock(AlertConfiguration.Rule.class);
        final AtomicReference<Optional<AlertStore.ValidationHandoffTargets>> frozen = new AtomicReference<>();

        Fixture() {
            runtime.validationFacts(facts, reclaim, null);
            when(facts.snapshot()).thenReturn(new NativeValidationAlertFacts.Snapshot(List.of(), true));
            when(store.validationHandoff(original, AT)).thenReturn(Optional.empty());
            when(evaluator.retentionPolicy()).thenReturn(AlertRetentionPolicy.defaults(AlertChannelPolicy.Deployment.ON_PREM));
            var identity = AlertConfiguration.Identity.create(AlertConfiguration.Kind.RULE, scope, "validation-rule");
            when(rule.header()).thenReturn(AlertConfiguration.Header.create(identity, AlertChannelPolicy.Deployment.ON_PREM, AT, "operator"));
            when(rule.enabled()).thenReturn(true);
            when(rule.typeId()).thenReturn(BuiltinAlarmTypes.VALIDATION_FAILED);
            when(rule.evaluationRevision()).thenReturn(1L);
            when(rule.resources()).thenReturn(new AlertConfiguration.Resources(Set.of("validation-task"), true, Set.of()));
            when(rule.matches(any())).thenReturn(true);
        }

        void progress() { ReflectionTestUtils.invokeMethod(runtime, "progressValidationCompletion", services, completion); }
        void status(AlertStore.ValidationHandoff status) { when(store.validationHandoff(original, AT)).thenReturn(Optional.of(status)); }
        void failures(List<NativeValidationAlertFacts.Failure> failures) {
            when(facts.snapshot()).thenReturn(new NativeValidationAlertFacts.Snapshot(failures, true));
        }
        void freezeAgainst(AlertStore.Planning view) {
            doAnswer(call -> {
                Function<AlertStore.Planning, Optional<AlertStore.ValidationHandoffTargets>> planner = call.getArgument(2);
                frozen.set(planner.apply(view));
                return false;
            }).when(store).freezeValidationHandoff(eq(original), eq(AT), any(Function.class));
        }
        AlertStore.Planning view(List<AlertConfiguration.Definition> definitions, List<AlertStore.Stored<AlertStateRecord.Head>> states, boolean isolated) {
            var setup = new StorageSetupScope("cluster", "installation", "setup", 1);
            var host = new AlertStore.Host(scope, setup, AlertChannelPolicy.Deployment.ON_PREM, () -> {});
            return new AlertStore.Planning(new AlertStore.PlanVersion(1, 1), host, definitions, states,
                    List.of(), Map.of(), Map.of(), Map.of(), Set.of(), isolated);
        }
        NativeValidationAlertFacts.Failure failure(ValidationReportAdmission.Task selected, String command) {
            return new NativeValidationAlertFacts.Failure(NativeValidationAlertFacts.Occurrence.command(selected, ValidationMode.FULL, command),
                    NativeValidationAlertFacts.Source.ORIGINAL_RUN, 1, "failed", AT.minusSeconds(1), null, CODE, null, 3);
        }
        AlertInput.Validation input(NativeValidationAlertFacts.Failure failure) {
            return ReflectionTestUtils.invokeMethod(runtime, "validationFailureInput", failure);
        }
        AlarmKey key() {
            var taskKey = new ValidationFaultEvidence.Task("flow", "task", task.generation(), CODE);
            return new AlarmKey(scope, taskKey.resource(), BuiltinAlarmTypes.VALIDATION_FAILED, "original-rule");
        }
        AlertStateRecord.Head head(ValidationFaultEvidence.Task selected, Set<String> occurrences, long floor, long recoveredBy) {
            var head = mock(AlertStateRecord.Head.class);
            var snapshot = mock(AlertSnapshot.class);
            var evaluation = mock(io.tapstate.core.alerting.AlertRule.class);
            var binding = mock(AlertIntent.Member.class);
            var key = new AlarmKey(scope, selected.resource(), BuiltinAlarmTypes.VALIDATION_FAILED, "original-rule");
            when(head.snapshot()).thenReturn(snapshot);
            when(snapshot.status()).thenReturn(AlertSnapshot.Status.FIRING);
            when(snapshot.episodeSequence()).thenReturn(1L);
            when(snapshot.rule()).thenReturn(evaluation);
            when(evaluation.key()).thenReturn(key);
            when(evaluation.revision()).thenReturn(1L);
            when(head.binding()).thenReturn(binding);
            var ruleIdentity = rule.header().identity();
            when(binding.ruleIdentity()).thenReturn(ruleIdentity);
            when(binding.evaluation()).thenReturn(evaluation);
            when(head.validationFault()).thenReturn(new ValidationFaultEvidence(selected, occurrences, floor, recoveredBy, "failed", AT.minusSeconds(1), false));
            return head;
        }
        AlertStore.ValidationRecovery recoverable() throws Exception {
            var taskKey = new ValidationFaultEvidence.Task("flow", "task", task.generation(), CODE);
            var head = head(taskKey, Set.of("a".repeat(64)), 1, 0);
            when(head.snapshot().rule().producerIncarnation()).thenReturn("original-producer");
            var target = new AlertStore.ValidationRecovery(head.snapshot().rule().key(), 1);
            when(store.state(eq(target.alarm()), any())).thenReturn(Optional.of(new AlertStore.Stored<>(1, head)));
            status(new AlertStore.ValidationHandoff(true, false, target, false));
            rules(List.of(rule));
            return target;
        }
        void rules(List<AlertConfiguration.Rule> definitions) throws Exception {
            Class<?> snapshot = Class.forName("io.tapstate.app.PipelineAlertRuntime$RuleSnapshot");
            Constructor<?> constructor = snapshot.getDeclaredConstructor(List.class, boolean.class);
            constructor.setAccessible(true);
            @SuppressWarnings("unchecked")
            var selected = (AtomicReference<Object>) ReflectionTestUtils.getField(runtime, "rules");
            selected.set(constructor.newInstance(definitions, true));
        }
        @Override public void close() { runtime.close(); }
    }
}
