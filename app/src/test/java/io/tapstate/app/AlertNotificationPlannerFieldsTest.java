package io.tapstate.app;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.tapstate.core.alerting.*;
import io.tapstate.spi.store.AlertStore;
import io.tapstate.spi.store.StorageSetupScope;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.test.util.ReflectionTestUtils;

import java.net.URI;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

/** Planning uses the original episode even when a later episode already occupies the current head. */
class AlertNotificationPlannerFieldsTest {
    private static final Instant T = Instant.parse("2026-12-05T00:00:00Z");
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final AlarmKey.Scope SCOPE = new AlarmKey.Scope("installation", "cluster");

    record Case(boolean cloud, String type, DeliveryKey.Kind kind, Map<String, String> fields) { }

    static Stream<Case> deliveries() {
        return Stream.of(false, true).flatMap(cloud -> Stream.of(DeliveryKey.Kind.FAULT, DeliveryKey.Kind.REMINDER, DeliveryKey.Kind.RECOVERY)
                .flatMap(kind -> Stream.of(
                        new Case(cloud, BuiltinAlarmTypes.VALIDATION_FAILED, kind,
                                Map.of("pipelineId", "original-pipeline", "taskId", "original-task", "errorCode", "TS0300015")),
                        new Case(cloud, BuiltinAlarmTypes.VALIDATION_FAILED, kind,
                                Map.of("pipelineId", "original-pipeline", "taskId", "original-task", "errorCode", "TS0300015", "runId", "original-run")),
                        new Case(cloud, BuiltinAlarmTypes.ENGINE_UNAVAILABLE, kind,
                                Map.of("nodeId", "original-node", "reason", "node-session-lost")))));
    }

    @ParameterizedTest
    @MethodSource("deliveries")
    void everyStatefulMessageFreezesSafeFieldsFromItsOriginalEpisode(Case sample) throws Exception {
        var deployment = sample.cloud() ? AlertChannelPolicy.Deployment.CLOUD_MANAGED : AlertChannelPolicy.Deployment.ON_PREM;
        var ruleIdentity = AlertConfiguration.Identity.create(AlertConfiguration.Kind.RULE, SCOPE, "rule");
        var resource = new AlarmKey.Resource(sample.type().equals(BuiltinAlarmTypes.VALIDATION_FAILED) ? "validation-task" : "cluster-node",
                "resource", "original-generation");
        var key = new AlarmKey(SCOPE, resource, sample.type(), ruleIdentity.incarnation());
        var rule = new AlertRule(key, 1, 1, "original-producer", Duration.ZERO, Duration.ZERO, Duration.ofSeconds(15), Duration.ofSeconds(5));
        var member = new AlertIntent.Member(rule, 1, ruleIdentity, 0);
        var policy = AlertIntent.Policy.capture(AlertRetentionPolicy.defaults(deployment));
        boolean recovery = sample.kind() == DeliveryKey.Kind.RECOVERY;
        var originalValue = new AlertSnapshot.Episode(1, T, AlarmSeverity.MAJOR,
                recovery ? T.plusSeconds(1) : null, recovery ? T.plusSeconds(1) : null,
                recovery ? AlertSnapshot.EndReason.RECOVERED : null);
        var original = new AlertStateRecord.Episode(rule, originalValue, policy, AlertStateRecord.Diagnostics.empty(false), false,
                new AlertIntent.BusinessFields(sample.type(), sample.fields()));

        var newerFields = sample.type().equals(BuiltinAlarmTypes.VALIDATION_FAILED)
                ? Map.of("pipelineId", "newer-pipeline", "taskId", "newer-task", "errorCode", "TS0300020", "runId", "newer-run")
                : Map.of("nodeId", "original-node", "reason", "out-of-memory");
        var newerValue = new AlertSnapshot.Episode(2, T.plusSeconds(2), AlarmSeverity.MAJOR, null, null, null);
        var newer = new AlertStateRecord.Episode(rule, newerValue, policy, AlertStateRecord.Diagnostics.empty(false), false,
                new AlertIntent.BusinessFields(sample.type(), newerFields));
        var newerSnapshot = new AlertSnapshot(rule, true, AlertSnapshot.Status.FIRING, AlertSnapshot.Quality.VALID,
                3, T.plusSeconds(2), null, null, 2, newerValue);
        var newerMember = new AlertIntent.Member(rule, 2, ruleIdentity, 0);
        var current = new AlertStateRecord.Head(newerSnapshot, deployment, AlertOwnership.unclaimed(), null, false, newer, newerMember);
        var setup = new StorageSetupScope(SCOPE.clusterId(), SCOPE.authorityId(), "setup", 1);

        AlertIntent.Route route;
        AlertIntent.Target target;
        String channel;
        String receiver;
        String targetId;
        if (sample.cloud()) {
            route = new AlertIntent.SystemRoute("managed-route", "managed-binding", 1);
            target = new AlertIntent.SdkTarget("managed-target", SCOPE.clusterId(), "managed-binding");
            channel = "cloud-sdk";
            receiver = "managed-target";
            targetId = SCOPE.clusterId();
        } else {
            var routeIdentity = AlertConfiguration.Identity.create(AlertConfiguration.Kind.SUBSCRIPTION, SCOPE, "subscription");
            route = new AlertIntent.ConfiguredRoute(routeIdentity, 1);
            var receiverIdentity = AlertConfiguration.Identity.create(AlertConfiguration.Kind.RECEIVER, SCOPE, "receiver");
            var transport = AlertReceiver.Webhook.fromEndpoint(URI.create("https://hooks.example.test/alerts"),
                    AlertReceiver.Authentication.NONE, null, AlertReceiver.Trust.SYSTEM);
            target = new AlertIntent.ReceiverTarget(receiverIdentity, 1, transport,
                    AlertReceiver.CredentialReference.create(receiverIdentity, AlertReceiver.authenticationIdentity(transport)));
            channel = "webhook";
            receiver = receiverIdentity.incarnation();
            targetId = AlertReceiver.httpsTargetId(transport);
        }
        var destination = new AlertNotificationPlanner.Destination(route, target, channel, receiver, targetId,
                MessageSettings.empty(), 1, new AlertGroupingClock.Policy(Duration.ZERO, Duration.ofSeconds(1), Duration.ofHours(1)), Set.of(), null);
        var delivery = new DeliveryKey(new DeliveryKey.NotificationRound(SCOPE, "group-original", "1", route.id(), route.incarnation(), sample.kind(), 1),
                channel, receiver, targetId);
        var host = new AlertStore.Host(SCOPE, setup, deployment, () -> { },
                sample.cloud() ? (AlertIntent.SystemRoute) route : null, sample.cloud() ? (AlertIntent.SdkTarget) target : null,
                ignored -> java.util.Optional.empty(), Set.of());
        var view = new AlertStore.Planning(new AlertStore.PlanVersion(1, 1), host, List.of(),
                List.of(new AlertStore.Stored<>(2, current)), List.of(), Map.of(),
                Map.of(member.episodeMember(), original, newerMember.episodeMember(), newer), Map.of(), Set.of());
        var planner = new AlertNotificationPlanner(mock(AlertStore.class), Clock.fixed(T.plusSeconds(3), ZoneOffset.UTC), "planner",
                sample.cloud() ? URI.create("https://cloud.example.test") : null, () -> { });

        var first = create(planner, view, destination, delivery, member, recovery, policy);
        var replay = create(planner, view, destination, delivery, member, recovery, policy);
        assertThat(first.state().payload()).isNotNull().isEqualTo(replay.state().payload());
        assertThat(first.frozen().identity()).isEqualTo(replay.frozen().identity());
        JsonNode wire = JSON.readTree(first.state().payload().bytes());
        JsonNode item = sample.cloud() ? wire.path("payload") : wire.path("items").get(0);
        assertThat(item).isNotNull();
        String kind = sample.kind().name().toLowerCase(java.util.Locale.ROOT);
        if (sample.cloud()) {
            assertThat(wire.path("type").asText()).isEqualTo("cluster.alert." + sample.type() + "." + kind);
            assertThat(wire.path("severity").asText()).isEqualTo(recovery ? "INFO" : "CRITICAL");
            assertThat(Instant.parse(wire.path("occurredAt").asText())).isEqualTo(recovery ? T.plusSeconds(1) : T);
            assertThat(item.path("originalSeverity").asText()).isEqualTo("MAJOR");
            assertThat(item.path("notificationKind").asText()).isEqualTo(kind);
        } else {
            assertThat(wire.path("kind").asText()).isEqualTo(kind);
            assertThat(item.path("state").asText()).isEqualTo(recovery ? "resolved" : "firing");
            assertThat(item.path("severity").asText()).isEqualTo("major");
            assertThat(Instant.parse(item.path("occurredAt").asText())).isEqualTo(T);
        }
        for (var field : sample.fields().entrySet()) assertThat(item.path(field.getKey()).asText()).isEqualTo(field.getValue());
        if (!sample.fields().containsKey("runId")) assertThat(item.has("runId")).isFalse();
        assertThat(new String(first.state().payload().bytes(), java.nio.charset.StandardCharsets.UTF_8))
                .doesNotContain("newer-pipeline", "newer-task", "newer-run");
    }

    private static AlertIntent.Record create(AlertNotificationPlanner planner, AlertStore.Planning view,
            AlertNotificationPlanner.Destination destination, DeliveryKey key, AlertIntent.Member member, boolean recovery,
            AlertIntent.Policy policy) {
        return ReflectionTestUtils.invokeMethod(planner, "create", view, destination, key, List.of(member),
                recovery ? DeliveryEvidence.RecoveryKind.RECOVERY : null, T.plusSeconds(3), null, null, policy);
    }
}
