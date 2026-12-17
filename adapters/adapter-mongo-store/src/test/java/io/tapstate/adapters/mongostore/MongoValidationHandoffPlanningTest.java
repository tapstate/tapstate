package io.tapstate.adapters.mongostore;

import com.mongodb.client.AggregateIterable;
import com.mongodb.client.ClientSession;
import com.mongodb.client.FindIterable;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoCursor;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.result.UpdateResult;
import io.tapstate.core.alerting.*;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.AlertStore;
import io.tapstate.spi.store.CacheAuthScope;
import io.tapstate.spi.store.CacheBusinessScope;
import io.tapstate.spi.store.CachePreparation;
import io.tapstate.spi.store.StorageBinding;
import io.tapstate.spi.store.StorageSetupScope;
import io.tapstate.spi.store.ValidationReportAdmission.Start;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.reflect.InvocationTargetException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** One local transaction callback decides whether its original completion can freeze a plan. */
class MongoValidationHandoffPlanningTest {
    private static final Instant AT = Instant.parse("2026-12-04T12:34:56Z");
    private static final Start ORIGINAL = MongoValidationSuccessHandoffStoreTest.start("cluster", "original");
    private static final CacheBusinessScope CACHE = new CacheBusinessScope("cluster", 1, "cache-original");

    @Test
    void missingCompletionAbortsBeforeCallingThePlanner() {
        var f = new Fixture();
        f.completion = null;
        assertThat(f.store.freezeValidationHandoff(ORIGINAL, AT, ignored -> {
            throw new AssertionError("A missing original cannot plan a new event");
        })).isFalse();
        verify(f.session).abortTransaction();
        assertThat(f.handoffUpdates).isZero();
    }

    @Test
    void replayAfterAnAlreadyFrozenPlanCannotConsultNewSubscriptions() {
        var f = new Fixture();
        f.completion.putAll(progress());
        assertThat(f.store.freezeValidationHandoff(ORIGINAL, AT, ignored -> {
            throw new AssertionError("Replay must not inspect new targets");
        })).isTrue();
        verify(f.session).abortTransaction();
        assertThat(f.handoffUpdates).isZero();
    }

    @Test
    void deferredPlanningReceivesTheOriginalVersionAndAbortsItsTemporaryFence() {
        var f = new Fixture();
        var calls = new AtomicInteger();
        assertThat(f.store.freezeValidationHandoff(ORIGINAL, AT, view -> {
            calls.incrementAndGet();
            assertThat(view.version()).isEqualTo(new AlertStore.PlanVersion(5, 9));
            assertThat(view.host()).isEqualTo(f.host);
            assertThat(view.definitions()).isEmpty();
            assertThat(view.states()).isEmpty();
            return Optional.empty();
        })).isFalse();
        assertThat(calls).hasValue(1);
        verify(f.session).abortTransaction();
        assertThat(f.handoffUpdates).isZero();
    }

    @Test
    void zeroTargetAdmissionCommitsAnExplicitFrozenResultAndReplaysThatOriginalResult() {
        var f = new Fixture();
        assertThat(f.store.freezeValidationHandoff(ORIGINAL, AT, view ->
                Optional.of(new AlertStore.ValidationHandoffTargets(List.of(), List.of())))).isTrue();
        assertThat(f.completion).containsAllEntriesOf(progress());
        assertThat(f.handoffUpdates).isEqualTo(1);
        verify(f.session, never()).abortTransaction();
        assertThat(f.store.freezeValidationHandoff(ORIGINAL, AT, ignored -> {
            throw new AssertionError("A committed empty plan must remain empty");
        })).isTrue();
        verify(f.session).abortTransaction();
        assertThat(f.handoffUpdates).isEqualTo(1);
    }

    @Test
    void anUnknownAdmissionReplyCanOnlyReplayItsFrozenOriginalTargets() {
        var f = new Fixture();
        f.loseReply = true;
        assertThatThrownBy(() -> f.store.freezeValidationHandoff(ORIGINAL, AT, view ->
                Optional.of(new AlertStore.ValidationHandoffTargets(List.of(), List.of()))))
                .isInstanceOfSatisfying(TapstateException.class, error ->
                        assertThat(error.code()).isEqualTo(io.tapstate.spi.store.IoError.STORE_UNAVAILABLE));
        assertThat(f.completion).containsAllEntriesOf(progress());
        f.loseReply = false;
        assertThat(f.store.freezeValidationHandoff(ORIGINAL, AT, ignored -> {
            throw new AssertionError("Lost acknowledgement must not reopen planning");
        })).isTrue();
        assertThat(f.handoffUpdates).isEqualTo(1);
    }

    @Test
    void obsoletePlannedVersionRefusesBeforeCurrentHostOrKeyWrites() {
        var f = new Fixture();
        assertThat(f.store.freezeValidationHandoff(ORIGINAL, AT, new AlertStore.PlanVersion(4, 9),
                List.of(), List.of())).isFalse();
        assertThat(f.transactions).isEqualTo(1);
        verify(f.bindings, never()).readForTransaction(any(ClientSession.class));
        verify(f.keys, never()).fenceWrite(any(SourceConfigWriteScope.class), anyString());
        assertThat(f.handoffUpdates).isZero();
    }

    @Test
    void explicitVersionAdmissionHasTheSameMissingAndReplayDecisions() {
        var f = new Fixture();
        f.completion = null;
        assertThat(f.store.freezeValidationHandoff(ORIGINAL, AT, new AlertStore.PlanVersion(5, 9),
                List.of(), List.of())).isFalse();
        f.completion = completion();
        f.completion.putAll(progress());
        assertThat(f.store.freezeValidationHandoff(ORIGINAL, AT, new AlertStore.PlanVersion(5, 9),
                List.of(), List.of())).isTrue();
        assertThat(f.handoffUpdates).isZero();
    }

    @Test
    void targetLimitsRefuseBeforeTransactionOrBeforeADeferredPlanCanPublish() {
        var f = new Fixture();
        var delivery = mock(AlertIntent.Record.class);
        var deliveries = java.util.Collections.nCopies(1001, delivery);
        assertThatThrownBy(() -> f.store.freezeValidationHandoff(ORIGINAL, AT,
                new AlertStore.PlanVersion(5, 9), deliveries, List.of()))
                .isInstanceOfSatisfying(TapstateException.class, error ->
                        assertThat(error.args()).containsEntry("action", "validation-handoff-target-limit"));
        assertThat(f.transactions).isZero();
        assertThatThrownBy(() -> f.store.freezeValidationHandoff(ORIGINAL, AT, ignored ->
                Optional.of(new AlertStore.ValidationHandoffTargets(deliveries, List.of()))))
                .isInstanceOf(TapstateException.class);
        assertThat(f.handoffUpdates).isZero();
        assertThatThrownBy(() -> f.store.freezeValidationHandoff(ORIGINAL, AT,
                new AlertStore.PlanVersion(5, 9), List.of(),
                java.util.Collections.nCopies(1001, new AlertStore.ValidationRecovery(
                        new AlarmKey(f.host.scope(), new AlarmKey.Resource("pipeline", "orders", "one"), "pipeline.failed", "rule"), 1))))
                .isInstanceOf(TapstateException.class);
    }

    @Test
    void absentOrFinishedDeliveryAndRecoveryProgressDoesNotAdvanceAnotherOriginal() {
        var f = new Fixture();
        f.completion = null;
        f.store.advanceValidationDeliveries(ORIGINAL, AT);
        var recovery = new AlertStore.ValidationRecovery(new AlarmKey(f.host.scope(),
                new AlarmKey.Resource("pipeline", "orders", "one"), "pipeline.failed", "rule"), 1);
        f.store.advanceValidationRecovery(ORIGINAL, AT, recovery);
        f.completion = completion();
        f.completion.putAll(progress());
        f.store.advanceValidationDeliveries(ORIGINAL, AT);
        f.store.advanceValidationRecovery(ORIGINAL, AT, recovery);
        assertThat(f.handoffUpdates).isZero();
    }

    @Test
    void aManagedOriginalEventFreezesOneDeliveryBatchWithItsOriginalIdentity() {
        var f = new Fixture(true);
        var event = managedEvent(f.host, f.host.scope(), f.host.managedRoute(), f.host.managedTarget());
        assertThat(f.store.freezeValidationHandoff(ORIGINAL, AT, view ->
                Optional.of(new AlertStore.ValidationHandoffTargets(List.of(event), List.of())))).isTrue();
        assertThat(f.completion).containsEntry("deliveryBatches", 1).containsEntry("nextDelivery", 0)
                .containsEntry("recoveryTargets", 0).containsEntry("nextRecovery", 0);
        assertThat(f.insertedBatches).singleElement().satisfies(batch -> {
            assertThat(batch.get("_id", Document.class))
                    .containsEntry("reservation", MongoValidationSuccessHandoffStore.key(ORIGINAL))
                    .containsEntry("ordinal", 0);
            assertThat(batch.getList("targets", Document.class)).singleElement().satisfies(row ->
                    assertThat(MongoAlertDeliveryCodec.readAny(f.host.scope(), row).value()).isEqualTo(event));
        });
        assertThat(f.store.freezeValidationHandoff(ORIGINAL, AT, ignored -> {
            throw new AssertionError("The accepted managed target is already frozen");
        })).isTrue();
        assertThat(f.insertedBatches).hasSize(1);
    }

    @Test
    void aFrozenEventCannotUseAnotherHostScopeOrManagedProfile() {
        var f = new Fixture(true);
        var foreign = managedEvent(f.host, new AlarmKey.Scope("foreign", "cluster"),
                f.host.managedRoute(), f.host.managedTarget());
        assertThatThrownBy(() -> f.store.freezeValidationHandoff(ORIGINAL, AT, view ->
                Optional.of(new AlertStore.ValidationHandoffTargets(List.of(foreign), List.of()))))
                .isInstanceOfSatisfying(TapstateException.class, error ->
                        assertThat(error.args()).containsEntry("action", "scope"));
        var differentRoute = new AlertIntent.SystemRoute("other-route", "other-binding", 1);
        var replacedRoute = managedEvent(f.host, f.host.scope(), differentRoute, f.host.managedTarget());
        assertThatThrownBy(() -> f.store.freezeValidationHandoff(ORIGINAL, AT, view ->
                Optional.of(new AlertStore.ValidationHandoffTargets(List.of(replacedRoute), List.of()))))
                .isInstanceOfSatisfying(TapstateException.class, error ->
                        assertThat(error.args()).containsEntry("action", "managed-sdk-profile"));
        var replacedTarget = managedEvent(f.host, f.host.scope(), f.host.managedRoute(),
                new AlertIntent.SdkTarget("other", "cluster", "other"));
        assertThatThrownBy(() -> f.store.freezeValidationHandoff(ORIGINAL, AT, view ->
                Optional.of(new AlertStore.ValidationHandoffTargets(List.of(replacedTarget), List.of()))))
                .isInstanceOf(TapstateException.class);
        assertThat(f.insertedBatches).isEmpty();
    }

    @Test
    void recoveryTargetsRequireAValidationFaultUnderThisExactHostScope() {
        var f = new Fixture(true);
        var resource = new AlarmKey.Resource("validation-task", "task", "original");
        var foreign = new AlertStore.ValidationRecovery(new AlarmKey(new AlarmKey.Scope("foreign", "cluster"),
                resource, BuiltinAlarmTypes.VALIDATION_FAILED, "rule"), 1);
        assertThatThrownBy(() -> f.store.freezeValidationHandoff(ORIGINAL, AT, view ->
                Optional.of(new AlertStore.ValidationHandoffTargets(List.of(), List.of(foreign)))))
                .isInstanceOfSatisfying(TapstateException.class, error ->
                        assertThat(error.args()).containsEntry("action", "foreign-validation-fault"));
        var otherType = new AlertStore.ValidationRecovery(new AlarmKey(f.host.scope(),
                resource, "pipeline.failed", "rule"), 1);
        assertThatThrownBy(() -> f.store.freezeValidationHandoff(ORIGINAL, AT, view ->
                Optional.of(new AlertStore.ValidationHandoffTargets(List.of(), List.of(otherType)))))
                .isInstanceOf(TapstateException.class);
        var absentFault = new AlertStore.ValidationRecovery(new AlarmKey(f.host.scope(),
                resource, BuiltinAlarmTypes.VALIDATION_FAILED, "rule"), 1);
        assertThatThrownBy(() -> f.store.freezeValidationHandoff(ORIGINAL, AT, view ->
                Optional.of(new AlertStore.ValidationHandoffTargets(List.of(), List.of(absentFault)))))
                .isInstanceOfSatisfying(TapstateException.class, error ->
                        assertThat(error.args()).containsEntry("action", "validation-recovery-original"));
    }

    @Test
    void aLaterFullCompletionFreezesOnlyItsApplicableOriginalFaultRound() {
        var f = new Fixture(true);
        var fault = recoveryHead(f.host, "matching");
        f.recoveryHead = fault;
        f.currentTask = new Document("closed", false).append("taskGeneration", ORIGINAL.task().generation().toString());
        when(f.definitions.load(f.session, AlertConfiguration.Kind.RULE, "original-rule"))
                .thenReturn(Optional.of(new MongoAlertConfigurationCodec.Stored(recoveryRule(f.host, "matching"), 1)));
        var target = new AlertStore.ValidationRecovery(fault.snapshot().rule().key(), 1);
        assertThat(f.store.freezeValidationHandoff(ORIGINAL, AT, view ->
                Optional.of(new AlertStore.ValidationHandoffTargets(List.of(), List.of(target))))).isTrue();
        assertThat(f.completion).containsEntry("recoveryTargets", 1);
        assertThat(f.insertedBatches).singleElement().satisfies(batch ->
                assertThat(batch.getList("targets", Document.class)).containsExactly(
                        new Document("alarm", MongoAlertStateCodec.key(target.alarm())).append("episode", 1L)));
    }

    @ParameterizedTest
    @ValueSource(strings = {"missing-head", "retired", "not-firing", "other-episode", "no-fault", "no-binding",
            "later-failure", "other-pipeline", "other-task", "other-generation", "missing-task", "closed-task",
            "recreated-task", "missing-rule", "recreated-rule", "changed-rule", "disabled-rule"})
    void unrelatedOrNoLongerEligibleFaultsCannotEnterTheOriginalRecoveryPlan(String damage) {
        var f = new Fixture(true);
        var fault = recoveryHead(f.host, damage);
        f.recoveryHead = damage.equals("missing-head") ? null : fault;
        f.currentTask = damage.equals("missing-task") ? null : new Document("closed", damage.equals("closed-task"))
                .append("taskGeneration", damage.equals("recreated-task") ? UUID.randomUUID().toString() : ORIGINAL.task().generation().toString());
        var currentRule = recoveryRule(f.host, damage);
        when(f.definitions.load(f.session, AlertConfiguration.Kind.RULE, "original-rule"))
                .thenReturn(damage.equals("missing-rule") ? Optional.empty()
                        : Optional.of(new MongoAlertConfigurationCodec.Stored(currentRule, 1)));
        var target = new AlertStore.ValidationRecovery(fault.snapshot().rule().key(), damage.equals("other-episode") ? 2 : 1);
        assertThatThrownBy(() -> f.store.freezeValidationHandoff(ORIGINAL, AT, view ->
                Optional.of(new AlertStore.ValidationHandoffTargets(List.of(), List.of(target)))))
                .isInstanceOfSatisfying(TapstateException.class, error ->
                        assertThat(error.args()).containsEntry("action", "validation-recovery-original"));
        assertThat(f.insertedBatches).isEmpty();
    }

    private static AlertConfiguration.Rule recoveryRule(AlertStore.Host host, String variant) {
        var identity = new AlertConfiguration.Identity(
                AlertConfiguration.Kind.RULE, host.scope(), "original-rule",
                variant.equals("recreated-rule") ? "22222222-2222-4222-8222-222222222222" : "11111111-1111-4111-8111-111111111111");
        var header = AlertConfiguration.Header.create(identity, host.deployment(), AT, "operator");
        if (variant.equals("changed-rule")) header = header.next(AT, "operator");
        return new AlertConfiguration.Rule(header, "Validation failure", BuiltinAlarmTypes.VALIDATION_FAILED,
                1, new AlertConfiguration.Resources(java.util.Set.of("validation-task"), true, java.util.Set.of()),
                Map.of(), null, !variant.equals("disabled-rule"), null, variant.equals("changed-rule") ? 2 : 1);
    }

    private static AlertStateRecord.Head recoveryHead(AlertStore.Host host, String variant) {
        var task = new ValidationFaultEvidence.Task(
                variant.equals("other-pipeline") ? "another-pipeline" : ORIGINAL.task().pipelineId(),
                variant.equals("other-task") ? "another-task" : ORIGINAL.task().taskId(),
                variant.equals("other-generation") ? UUID.randomUUID() : ORIGINAL.task().generation(), "TS0300015");
        var key = new AlarmKey(host.scope(), task.resource(), BuiltinAlarmTypes.VALIDATION_FAILED, "qualifier");
        var rule = new AlertRule(key, 1, 1, "producer", Duration.ZERO, Duration.ZERO,
                Duration.ofSeconds(30), Duration.ofSeconds(5));
        boolean resolved = variant.equals("retired") || variant.equals("not-firing");
        var episode = new AlertSnapshot.Episode(1, AT.minusSeconds(1),
                AlarmSeverity.MAJOR, resolved ? AT : null, resolved ? AT : null,
                resolved ? AlertSnapshot.EndReason.RECOVERED : null);
        var snapshot = new AlertSnapshot(rule, true,
                resolved ? AlertSnapshot.Status.RESOLVED : AlertSnapshot.Status.FIRING,
                AlertSnapshot.Quality.VALID, 1, AT, null, null, 1, episode);
        var storedEpisode = new AlertStateRecord.Episode(rule, episode,
                AlertIntent.Policy.capture(AlertRetentionPolicy.defaults(host.deployment())),
                AlertStateRecord.Diagnostics.empty(false), false);
        var evidence = ValidationFaultEvidence.first(task, "a".repeat(64), null, AT.minusSeconds(1),
                variant.equals("later-failure") ? 2 : 1);
        return new AlertStateRecord.Head(snapshot, host.deployment(),
                AlertOwnership.unclaimed(), variant.equals("retired") ? AT : null, false,
                storedEpisode, variant.equals("no-binding") ? null : new AlertIntent.Member(rule, 1,
                        recoveryRule(host, "matching").header().identity(), 0), null,
                variant.equals("no-fault") ? null : evidence);
    }

    @Test
    void aScopeSilenceAddedAfterFreezeRejectsTheSameSuccessAtSendTime() throws Throwable {
        var f = new Fixture();
        var scope = f.host.scope();
        var routeId = AlertConfiguration.Identity.create(AlertConfiguration.Kind.SUBSCRIPTION, scope, "successes");
        var receiverId = AlertConfiguration.Identity.create(AlertConfiguration.Kind.RECEIVER, scope, "receiver");
        var route = new AlertIntent.ConfiguredRoute(routeId, 1);
        var target = new AlertIntent.ReceiverTarget(receiverId, 1, AlertDeliveryFixtures.email(), null);
        var event = new AlertIntent.ValidationSuccess(MongoValidationSuccessHandoffStore.key(ORIGINAL), AT.minusSeconds(2),
                new AlertIntent.BusinessFields(BuiltinAlarmTypes.VALIDATION_SUCCEEDED,
                        Map.of("pipelineId", ORIGINAL.task().pipelineId(), "taskId", ORIGINAL.task().taskId(),
                                "runId", ORIGINAL.run().runId())), ORIGINAL.task().generation());
        var subscription = new AlertConfiguration.Subscription(
                AlertConfiguration.Header.create(routeId, f.host.deployment(), AT.minusSeconds(5), "operator"),
                "Validation successes", new AlertConfiguration.Match(
                        new AlertConfiguration.Resources(Set.of(event.resource().kind()), true, Set.of()),
                        Set.of(BuiltinAlarmTypes.VALIDATION_SUCCEEDED), Set.of()), true,
                List.of(new AlertConfiguration.RouteChannel("email", List.of(receiverId), MessageSettings.empty())), Set.of(),
                new AlertGroupingClock.Policy(Duration.ZERO, Duration.ofSeconds(1), Duration.ofMinutes(1)), List.of());
        when(f.definitions.load(f.session, AlertConfiguration.Kind.SUBSCRIPTION, routeId.id()))
                .thenReturn(Optional.of(new MongoAlertConfigurationCodec.Stored(subscription, 1)));
        var round = new DeliveryKey.NotificationRound(scope, event.originalKey(), "validation-success-v1",
                route.id(), route.incarnation(), DeliveryKey.Kind.EVENT, 1);
        var frozen = new AlertIntent.Frozen(
                new AlertIntent.Business(new DeliveryKey(round, "email", receiverId.incarnation(), "a@example.test")),
                new AlertChannelPolicy.Capability("email", 1, AlertChannelPolicy.Family.OP_EXTERNAL), route, target,
                new AlertIntent.Content("message/rfc822", AlertDeliveryFixtures.PAYLOAD.sha256(),
                        new AlertIntent.Template("validation-success", 1, 1, "en", MessageSettings.empty()), false),
                List.of(), ChannelRetryPolicy.emailDefaults(),
                AlertIntent.Policy.capture(AlertRetentionPolicy.defaults(f.host.deployment())),
                AT.minusSeconds(1), AT.minusSeconds(1).plus(ChannelRetryPolicy.emailDefaults().maximumAge()), null, event);

        checkSendEligibility(f, frozen);
        var silenceId = AlertConfiguration.Identity.create(AlertConfiguration.Kind.SILENCE, scope, "maintenance");
        var silence = new AlertConfiguration.Silence(
                AlertConfiguration.Header.create(silenceId, f.host.deployment(), AT, "operator"), "Maintenance",
                new AlertSilenceWindow(scope, true, Set.of(), Set.of(), AT, Duration.ofMinutes(2), null, null));
        f.silence = MongoAlertConfigurationCodec.write(silence, 0);
        assertThatThrownBy(() -> checkSendEligibility(f, frozen))
                .isInstanceOfSatisfying(TapstateException.class,
                        error -> assertThat(error.args()).containsEntry("action", "notification-silenced"));
    }

    private static void checkSendEligibility(Fixture f, AlertIntent.Frozen frozen) throws Throwable {
        var method = MongoAlertCoordinator.class.getDeclaredMethod("requireNotificationEligibility", ClientSession.class, AlertIntent.Frozen.class);
        method.setAccessible(true);
        try {
            method.invoke(f.store, f.session, frozen);
        } catch (InvocationTargetException failure) {
            throw failure.getCause();
        }
    }

    private static AlertIntent.Record managedEvent(AlertStore.Host host, AlarmKey.Scope scope,
            AlertIntent.SystemRoute route, AlertIntent.SdkTarget target) {
        var event = new AlertIntent.ValidationSuccess(MongoValidationSuccessHandoffStore.key(ORIGINAL), AT,
                new AlertIntent.BusinessFields(BuiltinAlarmTypes.VALIDATION_SUCCEEDED,
                        Map.of("pipelineId", ORIGINAL.task().pipelineId(), "taskId", ORIGINAL.task().taskId(),
                                "runId", ORIGINAL.run().runId())), ORIGINAL.task().generation());
        var round = new DeliveryKey.NotificationRound(scope, event.originalKey(),
                "validation-success-v1", route.id(), route.incarnation(), DeliveryKey.Kind.EVENT, 1);
        var identity = new AlertIntent.Business(new DeliveryKey(round, "cloud-sdk",
                target.incarnation(), target.logicalTargetId()));
        var payload = new AlertIntent.Payload("event".getBytes(java.nio.charset.StandardCharsets.UTF_8));
        var frozen = new AlertIntent.Frozen(identity, AlertChannelPolicy.CLOUD_EVENTS, route, target,
                new AlertIntent.Content("application/json", payload.sha256(),
                        new AlertIntent.Template("validation-success", 1, 1, "en", MessageSettings.empty()), false),
                List.of(), ChannelRetryPolicy.singleAttempt(java.time.Duration.ofSeconds(300), java.time.Duration.ofSeconds(30)),
                AlertIntent.Policy.capture(AlertRetentionPolicy.defaults(host.deployment())),
                AT, AT.plusSeconds(300), null, event);
        return AlertDeliveryFixtures.initial(frozen, payload, null);
    }

    private static Document progress() {
        return new Document("deliveryBatches", 0).append("nextDelivery", 0)
                .append("recoveryTargets", 0).append("nextRecovery", 0);
    }

    private static Document completion() {
        return MongoValidationSuccessHandoffStore.reservation(ORIGINAL, CACHE).append("phase", "COMPLETED")
                .append("completedAt", new Document("seconds", AT.getEpochSecond()).append("nanos", AT.getNano()));
    }

    @SuppressWarnings("unchecked")
    private static final class Fixture {
        final MongoConfigurationDomain domain = mock(MongoConfigurationDomain.class);
        final MongoDatabase database = mock(MongoDatabase.class);
        final SourceConfigCipherProvider keys = mock(SourceConfigCipherProvider.class);
        final MongoStorageBindingStore bindings = mock(MongoStorageBindingStore.class);
        final MongoAlertConfigurationStore definitions = mock(MongoAlertConfigurationStore.class);
        final ClientSession session = mock(ClientSession.class);
        final Map<String, MongoCollection<Document>> collections = new HashMap<>();
        final Document version = new Document("_id", "configuration").append("revision", 5L).append("alertWriteFence", 9L);
        final Document schema;
        final AlertStore.Host host;
        final MongoAlertCoordinator store;
        Document completion = completion();
        int transactions;
        int handoffUpdates;
        boolean loseReply;
        AlertStateRecord.Head recoveryHead;
        Document currentTask;
        Document silence;
        final List<Document> insertedBatches = new ArrayList<>();

        Fixture() { this(false); }

        Fixture(boolean managed) {
            var setup = new StorageSetupScope("cluster", "installation", "setup", 1);
            var deployment = managed ? AlertChannelPolicy.Deployment.CLOUD_MANAGED : AlertChannelPolicy.Deployment.ON_PREM;
            host = new AlertStore.Host(new AlarmKey.Scope("installation", "cluster"), setup,
                    deployment, () -> {}, managed ? new AlertIntent.SystemRoute("managed", "managed-binding", 1) : null,
                    managed ? new AlertIntent.SdkTarget("managed-target", "cluster", "managed-binding") : null,
                    ignored -> Optional.empty(), java.util.Set.of(AlertChannelPolicy.CLOUD_EVENTS));
            var cipher = mock(SourceConfigCipher.class);
            when(cipher.activeKeyId()).thenReturn("key-original");
            when(keys.currentForWrite()).thenReturn(cipher);
            when(keys.fenceWrite(any(SourceConfigWriteScope.class), eq("key-original"))).thenReturn(true);
            var binding = new StorageBinding(setup, managed ? StorageBinding.Mode.CLOUD : StorageBinding.Mode.OP, 1, managed ? "atlas-store" : "views",
                    new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB, "mongodb://fixture/cache", "cache", null));
            var loaded = mock(MongoStorageBindingStore.Loaded.class);
            when(loaded.binding()).thenReturn(binding);
            when(loaded.cachePreparation()).thenReturn(new CachePreparation("original-operation",
                    new CacheAuthScope("cluster", 1, managed ? StorageBinding.Mode.CLOUD : StorageBinding.Mode.OP, "cache-original", 1)));
            when(bindings.readForTransaction(session)).thenReturn(new MongoStorageBindingStore.TransactionFacts(
                    Optional.of(loaded), new Document("clusterId", "cluster").append("installationId", "installation")
                            .append("operationId", "setup").append("generation", 1L)));
            var alerting = MongoAlertStorageSchema.initialMarker("cluster", "key-original", "original-operation");
            alerting.put("installedVersion", MongoAlertStorageSchema.VERSION);
            alerting.get("queryPreparation", Document.class).put("indexContractVersion", 2);
            alerting.get("queryPreparation", Document.class).put("nextIndex", MongoAlertStorageSchema.QUERY_INDEXES.size());
            var validation = MongoValidationSchema.configurationMarker("original-operation", "READY", 0, CACHE);
            validation.put("successHandoff", new Document("formatVersion", 1)
                    .append("operationId", UUID.fromString("5a5982ea-4fb4-471c-b48d-7734e48a43bc").toString()).append("phase", "READY"));
            schema = new Document("installedVersion", 3).append("validation", validation).append("alerting", alerting);
            when(domain.currentAlertSchema()).thenReturn(alerting);
            when(session.hasActiveTransaction()).thenReturn(true);
            when(database.getCollection(anyString())).thenAnswer(call ->
                    collections.computeIfAbsent(call.getArgument(0), this::collection));
            when(domain.alertDefinitions(eq(host.scope()), any())).thenReturn(definitions);
            when(domain.alertTransaction(any(MongoReadBudget.class), any(Function.class))).thenAnswer(call -> {
                transactions++;
                Object result = ((Function<ClientSession, Object>) call.getArgument(1)).apply(session);
                if (loseReply) throw new TapstateException(io.tapstate.spi.store.IoError.STORE_UNAVAILABLE,
                        Map.of("detail", "controlled acknowledgement loss"), null);
                return result;
            });
            store = new MongoAlertCoordinator(domain, database, keys, mock(MongoConfigurationArtifactStore.class),
                    mock(MongoConfigurationSecurityStores.class), bindings, host, BuiltinAlarmTypes.catalog(),
                    Clock.fixed(AT, ZoneOffset.UTC));
        }

        private MongoCollection<Document> collection(String name) {
            MongoCollection<Document> rows = mock(MongoCollection.class);
            when(rows.find(eq(session), any(Bson.class))).thenAnswer(call -> {
                var filter = (Document) call.getArgument(1);
                Document found = null;
                if (name.equals(SystemCollections.SCHEMA_MIGRATIONS.collectionName())) found = schema;
                if (name.equals(SystemCollections.CONFIGURATION_VERSION.collectionName())) found = version;
                if (name.equals(SystemCollections.ALERT_INSTANCES.collectionName()) && recoveryHead != null)
                    found = MongoAlertStateEnvelope.head(recoveryHead, 1);
                if (name.equals(SystemCollections.ALERT_EPISODES.collectionName()) && recoveryHead != null)
                    found = MongoAlertStateEnvelope.episode(recoveryHead.episode());
                if (name.equals(SystemCollections.VALIDATION_TASKS.collectionName())) found = currentTask;
                if (name.equals(SystemCollections.VALIDATION_SUCCESS_HANDOFFS.collectionName())) {
                    if ("quota".equals(filter.get("_id"))) found = new Document("_id", "quota").append("clusterId", "cluster")
                            .append("reservations", 1).append("batches", 0).append("batchBytes", 0L);
                    else if (filter.get("_id") instanceof Document id) {
                        found = insertedBatches.stream().filter(batch -> id.equals(batch.get("_id"))).findFirst().orElse(null);
                    } else found = completion;
                }
                return query(found);
            });
            var aggregate = aggregate();
            if (name.equals(SystemCollections.ALERT_SILENCES.collectionName())) {
                when(aggregate.into(any())).thenAnswer(call -> {
                    var output = (java.util.Collection<Document>) call.getArgument(0);
                    if (silence != null) output.add(new Document("_id", silence.get("_id"))
                            .append("formatVersion", silence.get("formatVersion")).append("kind", silence.get("kind"))
                            .append("record", silence));
                    return output;
                });
            }
            when(rows.aggregate(eq(session), any(List.class))).thenReturn(aggregate);
            org.mockito.Mockito.doAnswer(call -> {
                if (name.equals(SystemCollections.VALIDATION_SUCCESS_HANDOFFS.collectionName()))
                    insertedBatches.add(call.getArgument(1));
                return null;
            }).when(rows).insertOne(eq(session), any(Document.class));
            when(rows.updateOne(eq(session), any(Bson.class), any(Bson.class))).thenAnswer(call -> {
                if (name.equals(SystemCollections.VALIDATION_SUCCESS_HANDOFFS.collectionName())) {
                    handoffUpdates++;
                    var update = (Document) call.getArgument(2);
                    if (update.get("$set") instanceof Document fields) completion.putAll(fields);
                }
                return UpdateResult.acknowledged(1, 1L, null);
            });
            return rows;
        }

        private static FindIterable<Document> query(Document row) {
            FindIterable<Document> value = mock(FindIterable.class, RETURNS_SELF);
            when(value.first()).thenReturn(row);
            when(value.into(any(java.util.Collection.class))).thenAnswer(call -> call.getArgument(0));
            MongoCursor<Document> cursor = mock(MongoCursor.class);
            when(cursor.hasNext()).thenReturn(false);
            when(value.iterator()).thenReturn(cursor);
            return value;
        }

        private static AggregateIterable<Document> aggregate() {
            AggregateIterable<Document> value = mock(AggregateIterable.class, RETURNS_SELF);
            when(value.into(any(java.util.Collection.class))).thenAnswer(call -> call.getArgument(0));
            return value;
        }
    }
}
