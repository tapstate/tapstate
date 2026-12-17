package io.tapstate.core.alerting;

import io.tapstate.core.common.TapstateException;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static io.tapstate.core.alerting.AlertChannelPolicy.Deployment.CLOUD_MANAGED;
import static io.tapstate.core.alerting.BuiltinAlarmTypes.ENGINE_UNAVAILABLE;
import static io.tapstate.core.alerting.BuiltinAlarmTypes.VALIDATION_FAILED;
import static io.tapstate.core.alerting.BuiltinAlarmTypes.VALIDATION_SUCCEEDED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ValidationNotificationContractTest {
    private static final Instant AT = Instant.parse("2026-10-01T10:00:00Z");
    private static final AlarmKey.Scope SCOPE = new AlarmKey.Scope("organization", "cluster");
    private static final UUID GENERATION = UUID.fromString("6bf086f1-d323-4c7f-b88d-329c9402028e");
    private static final String KEY = "a".repeat(64);
    private static final Map<String, String> RUN = Map.of("pipelineId", "pipeline", "taskId", "task", "runId", "run");

    @Test
    void aScheduleFailureMayOmitTheRunButACompletedRunKeepsAnOwnedCopyOfItsFields() {
        var original = new HashMap<>(RUN);
        var success = new AlertIntent.BusinessFields(VALIDATION_SUCCEEDED, original);
        original.put("runId", "later-run");
        assertThat(success.values()).containsEntry("runId", "run");
        assertThat(new AlertIntent.BusinessFields(VALIDATION_FAILED,
                Map.of("pipelineId", "pipeline", "taskId", "task", "errorCode", "TS0300015")).values())
                .doesNotContainKey("runId");
        assertThat(new AlertIntent.BusinessFields(VALIDATION_FAILED,
                Map.of("pipelineId", "pipeline", "taskId", "task", "errorCode", "TS0300015", "runId", "run")).values())
                .containsEntry("runId", "run");
    }

    @ParameterizedTest
    @ValueSource(strings = {"out-of-memory", "node-session-lost", "unexpected-stop"})
    void nodeFaultPublishesOnlyItsProductReason(String reason) {
        assertThat(new AlertIntent.BusinessFields(ENGINE_UNAVAILABLE, Map.of("nodeId", "node", "reason", reason))
                .values()).containsOnlyKeys("nodeId", "reason").containsEntry("reason", reason);
    }

    @Test
    void invalidBusinessFieldsCannotLeakThroughTheDeliveryEnvelope() {
        rejectedFields(VALIDATION_SUCCEEDED, Map.of("pipelineId", "pipeline", "taskId", "task"));
        rejectedFields(VALIDATION_FAILED, RUN);
        rejectedFields(VALIDATION_FAILED, Map.of("pipelineId", "pipeline", "taskId", "task",
                "errorCode", "TS0300015", "stack", "private"));
        rejectedFields(ENGINE_UNAVAILABLE, Map.of("nodeId", "node", "reason", "driver trace"));
        rejectedFields(ENGINE_UNAVAILABLE, Map.of("nodeId", "node"));
        rejectedFields("pipeline.failed", RUN);
        rejectedFields(VALIDATION_FAILED,
                Map.of("pipelineId", "pipeline", "taskId", "task", "errorCode", "e".repeat(129)));
        rejectedFields(VALIDATION_SUCCEEDED,
                Map.of("pipelineId", "pipeline", "taskId", "t".repeat(513), "runId", "run"));
    }

    @Test
    void successMatchesAnExplicitActiveSubscriptionAndTheOriginalResource() {
        var event = success();
        var matching = new AlertConfiguration.Resources(Set.of("validation-task"), false, Set.of(event.resource()));
        var foreign = new AlertConfiguration.Resources(Set.of("validation-task"), false,
                Set.of(new AlarmKey.Resource("validation-task", event.resource().id(), UUID.randomUUID().toString())));
        var all = new AlertConfiguration.Resources(Set.of("validation-task"), true, Set.of());
        assertThat(event.resource().incarnation()).isEqualTo(GENERATION.toString());
        assertThat(event.matches(route(matching, Set.of(VALIDATION_SUCCEEDED), Set.of(), true, false))).isTrue();
        assertThat(event.matches(route(foreign, Set.of(VALIDATION_SUCCEEDED), Set.of(), true, false))).isFalse();
        assertThat(event.matches(route(all, Set.of(), Set.of(), true, false))).isFalse();
        assertThat(event.matches(route(all, Set.of(VALIDATION_FAILED), Set.of(), true, false))).isFalse();
        assertThat(event.matches(route(all, Set.of(VALIDATION_SUCCEEDED), Set.of(AlarmSeverity.MAJOR), true, false))).isFalse();
        assertThat(event.matches(route(all, Set.of(VALIDATION_SUCCEEDED), Set.of(), false, false))).isFalse();
        assertThat(event.matches(route(all, Set.of(VALIDATION_SUCCEEDED), Set.of(), true, true))).isFalse();
    }

    @Test
    void aSuccessCanOnlyFreezeItsOwnFirstEventRound() {
        var event = success();
        var valid = frozen(event, KEY, "validation-success-v1", DeliveryKey.Kind.EVENT, 1);
        assertThat(valid.validationSuccess()).isEqualTo(event);
        assertThat(valid.members()).isEmpty();
        assertThatThrownBy(() -> frozen(event, "b".repeat(64), "validation-success-v1", DeliveryKey.Kind.EVENT, 1))
                .isInstanceOf(TapstateException.class);
        assertThatThrownBy(() -> frozen(event, KEY, "wrong-incarnation", DeliveryKey.Kind.EVENT, 1))
                .isInstanceOf(TapstateException.class);
        assertThatThrownBy(() -> frozen(event, KEY, "validation-success-v1", DeliveryKey.Kind.FAULT, 1))
                .isInstanceOf(TapstateException.class);
        assertThatThrownBy(() -> frozen(event, KEY, "validation-success-v1", DeliveryKey.Kind.EVENT, 2))
                .isInstanceOf(TapstateException.class);
        assertThatThrownBy(() -> new AlertIntent.ValidationSuccess("bad-key", AT, event.fields(), GENERATION))
                .isInstanceOf(TapstateException.class);
        assertThatThrownBy(() -> new AlertIntent.ValidationSuccess(KEY, AT,
                new AlertIntent.BusinessFields(ENGINE_UNAVAILABLE, Map.of("nodeId", "node", "reason", "unexpected-stop")),
                GENERATION)).isInstanceOf(TapstateException.class);
    }

    private static AlertIntent.Frozen frozen(AlertIntent.ValidationSuccess success, String subject,
            String incarnation, DeliveryKey.Kind kind, long round) {
        var channel = AlertChannelPolicy.CLOUD_EVENTS;
        var route = new AlertIntent.SystemRoute("route", "route-binding", 1);
        var key = new DeliveryKey(new DeliveryKey.NotificationRound(SCOPE, subject, incarnation,
                route.id(), route.incarnation(), kind, round), channel.typeId(), "receiver", SCOPE.clusterId());
        var content = new AlertIntent.Content("application/json", KEY,
                new AlertIntent.Template("validation", 1, 1, "en", MessageSettings.empty()), false);
        var retry = ChannelRetryPolicy.singleAttempt(Duration.ofMinutes(5), Duration.ofSeconds(30));
        return new AlertIntent.Frozen(new AlertIntent.Business(key), channel, route,
                new AlertIntent.SdkTarget("receiver", SCOPE.clusterId(), "target-binding"), content,
                List.of(), retry, AlertIntent.Policy.capture(AlertRetentionPolicy.defaults(CLOUD_MANAGED)),
                AT, AT.plus(Duration.ofMinutes(5)), null, success);
    }

    private static AlertIntent.ValidationSuccess success() {
        return new AlertIntent.ValidationSuccess(KEY, AT,
                new AlertIntent.BusinessFields(VALIDATION_SUCCEEDED, RUN), GENERATION);
    }

    private static AlertConfiguration.Subscription route(AlertConfiguration.Resources resources, Set<String> types,
            Set<AlarmSeverity> severities, boolean enabled, boolean retired) {
        var identity = AlertConfiguration.Identity.create(AlertConfiguration.Kind.SUBSCRIPTION, SCOPE, "route");
        var header = AlertConfiguration.Header.create(identity, AlertChannelPolicy.Deployment.ON_PREM, AT, "operator");
        if (retired) header = header.retire(AT, "operator");
        var receiver = AlertConfiguration.Identity.create(AlertConfiguration.Kind.RECEIVER, SCOPE, "receiver");
        var channel = new AlertConfiguration.RouteChannel("webhook", List.of(receiver), MessageSettings.empty());
        return new AlertConfiguration.Subscription(header, "Validation events",
                new AlertConfiguration.Match(resources, types, severities), enabled, List.of(channel), Set.of(),
                new AlertGroupingClock.Policy(Duration.ZERO, Duration.ofSeconds(1), Duration.ofMinutes(5)), List.of());
    }

    private static void rejectedFields(String type, Map<String, String> fields) {
        assertThatThrownBy(() -> new AlertIntent.BusinessFields(type, fields)).isInstanceOf(TapstateException.class);
    }
}
