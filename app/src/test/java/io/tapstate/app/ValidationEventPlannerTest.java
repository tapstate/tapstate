package io.tapstate.app;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.tapstate.core.alerting.*;
import io.tapstate.spi.store.AlertStore;
import io.tapstate.spi.store.StorageSetupScope;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ValidationEventPlannerTest {
    private static final Instant COMPLETED = Instant.parse("2026-12-05T00:00:00Z");
    private static final Instant ACCEPTED = COMPLETED.plusSeconds(120);
    private static final Clock CLOCK = Clock.fixed(ACCEPTED, ZoneOffset.UTC);
    private static final AlarmKey.Scope SCOPE = new AlarmKey.Scope("installation", "cluster");
    private static final AlertIntent.ValidationSuccess EVENT = new AlertIntent.ValidationSuccess("a".repeat(64), COMPLETED,
            new AlertIntent.BusinessFields("validation.succeeded", Map.of("pipelineId", "pipeline", "taskId", "task", "runId", "run")),
            UUID.fromString("31a038ec-4d55-4bad-a90f-8a2f917a6c7d"));

    @Test void explicitSubscriptionsFreezeOneHundredAndOneUniqueReceiverTargetsDeterministically() {
        var definitions = new ArrayList<AlertConfiguration.Definition>();
        AlertReceiver first = null;
        for (int index = 0; index < 101; index++) {
            var receiver = receiver("receiver-" + index, "https://hooks.example.test/" + index);
            if (first == null) first = receiver;
            definitions.add(receiver);
            definitions.add(subscription("route-" + index, receiver, Set.of("validation.succeeded"), Set.of(), EVENT.resource()));
        }
        definitions.add(subscription("zz-duplicate", first, Set.of("validation.succeeded"), Set.of(), EVENT.resource()));
        var before = freeze(op(definitions), EVENT);
        assertThat(before).hasSize(101);
        assertThat(before.stream().map(record -> record.frozen().identity().deliveryId())).doesNotHaveDuplicates();
        assertThat(before).allSatisfy(record -> {
            assertThat(record.frozen().members()).isEmpty();
            assertThat(record.frozen().validationSuccess()).isEqualTo(EVENT);
            var key = ((AlertIntent.Business) record.frozen().identity()).key();
            assertThat(key.notification().kind()).isEqualTo(DeliveryKey.Kind.EVENT);
            assertThat(key.notification().subjectId()).isEqualTo(EVENT.originalKey());
            assertThat(key.notification().subjectIncarnation()).isEqualTo("validation-success-v1");
            assertThat(record.state().payload()).isNotNull();
        });
        Collections.reverse(definitions);
        var replay = freeze(op(definitions), EVENT);
        assertThat(replay).containsExactlyInAnyOrderElementsOf(before);
    }

    @Test void wildcardTypeAndStatefulSeverityFiltersCannotSubscribeToSuccess() {
        var receiver = receiver("receiver", "https://hooks.example.test/events");
        var otherGeneration = new AlarmKey.Resource(EVENT.resource().kind(), EVENT.resource().id(), UUID.randomUUID().toString());
        var definitions = List.<AlertConfiguration.Definition>of(receiver,
                subscription("all-types", receiver, Set.of(), Set.of(), EVENT.resource()),
                subscription("fault-only", receiver, Set.of("validation.failed"), Set.of(), EVENT.resource()),
                subscription("major-only", receiver, Set.of("validation.succeeded"), Set.of(AlarmSeverity.MAJOR), EVENT.resource()),
                subscription("other-generation", receiver, Set.of("validation.succeeded"), Set.of(), otherGeneration));
        assertThat(freeze(op(definitions), EVENT)).isEmpty();
    }

    @Test void successfulWebhookContainsOnlyTheOriginalRunAndCompletion() throws Exception {
        var receiver = receiver("receiver", "https://hooks.example.test/events");
        var record = freeze(op(List.of(receiver, subscription("route", receiver, Set.of("validation.succeeded"), Set.of(), EVENT.resource()))), EVENT)
                .getFirst();
        var wire = new ObjectMapper().readTree(record.state().payload().bytes());
        assertThat(wire.path("kind").asText()).isEqualTo("event");
        var item = wire.path("items").get(0);
        assertThat(item.path("alarmTypeId").asText()).isEqualTo("validation.succeeded");
        assertThat(item.path("severity").asText()).isEqualTo("info");
        assertThat(item.path("occurredAt").asText()).isEqualTo(COMPLETED.toString());
        assertThat(item.path("pipelineId").asText()).isEqualTo("pipeline");
        assertThat(item.path("taskId").asText()).isEqualTo("task");
        assertThat(item.path("runId").asText()).isEqualTo("run");
        assertThat(item.has("episode")).isFalse();
        assertThat(record.frozen().route()).isInstanceOf(AlertIntent.ConfiguredRoute.class);
    }

    @Test void configuredEmailAndInstalledHttpsExtensionsUseTheirOriginalReceiverContracts() {
        var emailIdentity = AlertConfiguration.Identity.create(AlertConfiguration.Kind.RECEIVER, SCOPE, "email");
        var email = new AlertReceiver(AlertConfiguration.Header.create(emailIdentity, AlertChannelPolicy.Deployment.ON_PREM, COMPLETED, "operator"),
                "Email", true, 1, new AlertReceiver.Email("smtp.example.test", 465, AlertReceiver.Encryption.IMPLICIT_TLS,
                AlertReceiver.Authentication.NONE, null, "alerts@example.test", List.of("operator@example.test"), AlertReceiver.Trust.SYSTEM), null);
        var genericIdentity = AlertConfiguration.Identity.create(AlertConfiguration.Kind.RECEIVER, SCOPE, "extension");
        var transport = AlertReceiver.HttpsJson.fromEndpoint("incident", 1, URI.create("https://hooks.example.test/incident"),
                AlertReceiver.Authentication.NONE, null, AlertReceiver.Trust.SYSTEM, Map.of());
        var generic = new AlertReceiver(AlertConfiguration.Header.create(genericIdentity, AlertChannelPolicy.Deployment.ON_PREM, COMPLETED, "operator"),
                "Incident", true, 1, transport, AlertReceiver.CredentialReference.create(genericIdentity, AlertReceiver.authenticationIdentity(transport)));
        var definitions = List.<AlertConfiguration.Definition>of(email, generic,
                subscription("email-route", email, Set.of("validation.succeeded"), Set.of(), EVENT.resource()),
                subscription("extension-route", generic, Set.of("validation.succeeded"), Set.of(), EVENT.resource()));
        var withoutExtension = freeze(op(definitions), EVENT);
        assertThat(withoutExtension).hasSize(1);
        assertThat(withoutExtension.getFirst().frozen().content().contentType()).isEqualTo("message/rfc822");
        assertThat(withoutExtension.getFirst().state().payload()).isNotNull();
        var host = new AlertStore.Host(SCOPE, setup(), AlertChannelPolicy.Deployment.ON_PREM, () -> { }).withChannels(
                Set.of(new AlertChannelPolicy.Capability("incident", 1, AlertChannelPolicy.Family.OP_EXTERNAL)));
        var installed = freeze(view(host, definitions), EVENT);
        assertThat(installed).hasSize(2);
        assertThat(installed.stream().map(record -> record.frozen().identity().channelType()))
                .containsExactlyInAnyOrder("email", "incident");
        assertThat(installed).allSatisfy(record -> assertThat(record.state().payload()).isNotNull());
    }

    @Test void aCurrentOpScopeSilenceSuppressesTheSuccessAtItsOriginalFreeze() {
        var receiver = receiver("receiver", "https://hooks.example.test/events");
        var route = subscription("route", receiver, Set.of("validation.succeeded"), Set.of(), EVENT.resource());
        var id = AlertConfiguration.Identity.create(AlertConfiguration.Kind.SILENCE, SCOPE, "scope");
        var header = AlertConfiguration.Header.create(id, AlertChannelPolicy.Deployment.ON_PREM, COMPLETED, "operator");
        var active = new AlertConfiguration.Silence(header, "Maintenance",
                new AlertSilenceWindow(SCOPE, true, Set.of(), Set.of(), ACCEPTED, Duration.ofMinutes(1), null, null));
        var expired = new AlertConfiguration.Silence(header, "Finished maintenance",
                new AlertSilenceWindow(SCOPE, true, Set.of(), Set.of(), COMPLETED, Duration.ofMinutes(1), null, null));

        assertThat(freeze(op(List.of(receiver, route, expired)), EVENT)).hasSize(1);
        assertThat(freeze(op(List.of(receiver, route, active)), EVENT)).isEmpty();
    }

    @Test void managedSuccessUsesOneFiniteSdkDeliveryWithTheOriginalKey() throws Exception {
        var host = cloud(Set.of(AlertChannelPolicy.CLOUD_EVENTS));
        var view = view(host, List.of());
        var records = ValidationEventPlanner.freeze(view, EVENT, URI.create("https://cloud.example.test"), CLOCK,
                AlertRetentionPolicy.defaults(AlertChannelPolicy.Deployment.CLOUD_MANAGED));
        assertThat(records).hasSize(1);
        var record = records.getFirst();
        assertThat(record.frozen().retry().maximumTotalAttempts()).isOne();
        assertThat(record.frozen().members()).isEmpty();
        assertThat(record.frozen().channel()).isEqualTo(AlertChannelPolicy.CLOUD_EVENTS);
        var wire = new ObjectMapper().readTree(record.state().payload().bytes());
        assertThat(wire.path("type").asText()).isEqualTo("cluster.validation.succeeded");
        assertThat(wire.path("severity").asText()).isEqualTo("INFO");
        assertThat(wire.path("occurredAt").asText()).isEqualTo(COMPLETED.toString());
        assertThat(wire.path("payload").path("runId").asText()).isEqualTo("run");
        assertThat(ValidationEventPlanner.freeze(view, EVENT, URI.create("https://cloud.example.test"), CLOCK,
                AlertRetentionPolicy.defaults(AlertChannelPolicy.Deployment.CLOUD_MANAGED))).containsExactly(record);
    }

    @Test void incompleteOrForbiddenManagedRouteHasNoDestination() {
        var retention = AlertRetentionPolicy.defaults(AlertChannelPolicy.Deployment.CLOUD_MANAGED);
        for (URI origin : new URI[]{null, URI.create("http://cloud.example.test"), URI.create("https://user@cloud.example.test")})
            assertThat(ValidationEventPlanner.freeze(view(cloud(Set.of(AlertChannelPolicy.CLOUD_EVENTS)), List.of()),
                    EVENT, origin, CLOCK, retention)).isEmpty();
        assertThat(ValidationEventPlanner.freeze(view(cloud(Set.of()), List.of()), EVENT,
                URI.create("https://cloud.example.test"), CLOCK, retention)).isEmpty();
        var host = new AlertStore.Host(SCOPE, setup(), AlertChannelPolicy.Deployment.CLOUD_MANAGED, () -> { });
        assertThat(ValidationEventPlanner.freeze(view(host, List.of()), EVENT,
                URI.create("https://cloud.example.test"), CLOCK, retention)).isEmpty();
    }

    @Test void anIsolatedPlanningSnapshotCannotAdmitItsVisibleTargetPrefix() {
        var receiver = receiver("receiver", "https://hooks.example.test/events");
        var current = op(List.of(receiver, subscription("route", receiver, Set.of("validation.succeeded"), Set.of(), EVENT.resource())));
        var incomplete = new AlertStore.Planning(current.version(), current.host(), current.definitions(), current.states(),
                current.schedules(), current.intents(), current.episodes(), current.limits(), current.dependencies(), true);
        assertThatThrownBy(() -> freeze(incomplete, EVENT)).isInstanceOf(io.tapstate.core.common.TapstateException.class);
    }

    @Test void anOversizedCompleteTargetSetRefusesTheWholeAdmission() {
        var definitions = new ArrayList<AlertConfiguration.Definition>();
        for (int index = 0; index <= ValidationEventPlanner.MAX_TARGETS; index++) {
            var receiver = receiver("receiver-" + index, "https://hooks.example.test/" + index);
            definitions.add(receiver);
            definitions.add(subscription("route-" + index, receiver, Set.of("validation.succeeded"), Set.of(), EVENT.resource()));
        }
        assertThatThrownBy(() -> freeze(op(definitions), EVENT)).isInstanceOf(io.tapstate.core.common.TapstateException.class);
    }

    @Test void aPlanningProfileCannotApplyAnotherDeploymentsRetentionPolicy() {
        var view = op(List.of());
        var foreign = AlertRetentionPolicy.defaults(AlertChannelPolicy.Deployment.CLOUD_MANAGED);
        assertThatThrownBy(() -> ValidationEventPlanner.freeze(view, EVENT, null, CLOCK, foreign))
                .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                        failure -> assertThat(failure.args()).containsEntry("field", "validation-event-profile"));
    }

    @Test void managedSuccessRequiresAnAddressableOriginAndBothManagedBindings() {
        var retention = AlertRetentionPolicy.defaults(AlertChannelPolicy.Deployment.CLOUD_MANAGED);
        var unaddressable = URI.create("https:/without-a-host");
        assertThat(ValidationEventPlanner.freeze(view(cloud(Set.of(AlertChannelPolicy.CLOUD_EVENTS)), List.of()),
                EVENT, unaddressable, CLOCK, retention)).isEmpty();
        var noTarget = new AlertStore.Host(SCOPE, setup(), AlertChannelPolicy.Deployment.CLOUD_MANAGED, () -> {},
                new AlertIntent.SystemRoute("managed-route", "binding", 1), null,
                ignored -> java.util.Optional.empty(), Set.of(AlertChannelPolicy.CLOUD_EVENTS));
        assertThat(ValidationEventPlanner.freeze(view(noTarget, List.of()), EVENT,
                URI.create("https://cloud.example.test"), CLOCK, retention)).isEmpty();
    }

    @Test void retiredDisabledAndForeignReceiversCannotReceiveAnOldCompletion() {
        var original = receiver("inactive-receiver", "https://hooks.example.test/events");
        var route = subscription("route", original, Set.of("validation.succeeded"), Set.of(), EVENT.resource());
        var disabled = original.edit(original.name(), false, original.transport(), original.credentials(), ACCEPTED, "operator");
        assertThat(freeze(op(List.of(disabled, route)), EVENT)).isEmpty();
        assertThat(freeze(op(List.of(original.retire(ACCEPTED, "operator"), route)), EVENT)).isEmpty();
        var foreignScope = new AlarmKey.Scope("another-installation", "cluster");
        var identity = AlertConfiguration.Identity.create(AlertConfiguration.Kind.RECEIVER, foreignScope, "foreign");
        var foreign = new AlertReceiver(AlertConfiguration.Header.create(identity, AlertChannelPolicy.Deployment.ON_PREM,
                COMPLETED, "operator"), "Foreign", true, 1, original.transport(),
                AlertReceiver.CredentialReference.create(identity, AlertReceiver.authenticationIdentity(original.transport())));
        assertThat(freeze(op(List.of(foreign, route)), EVENT)).isEmpty();
    }

    @Test void anUnpublishedOrForeignSubscriptionCannotClaimTheOriginalReceiver() {
        var receiver = receiver("receiver", "https://hooks.example.test/events");
        var saved = subscription("route", receiver, Set.of("validation.succeeded"), Set.of(), EVENT.resource());
        var unpublished = new AlertConfiguration.Subscription(saved.header(), saved.name(), saved.match(), saved.enabled(),
                saved.channels(), saved.groupBy(), saved.grouping(), saved.inhibition(), 0);
        assertThat(freeze(op(List.of(receiver, unpublished)), EVENT)).isEmpty();
        var identity = AlertConfiguration.Identity.create(AlertConfiguration.Kind.SUBSCRIPTION,
                new AlarmKey.Scope("other-installation", "cluster"), "foreign-route");
        var foreignReceiver = AlertConfiguration.Identity.create(AlertConfiguration.Kind.RECEIVER, identity.scope(), "receiver");
        var foreign = new AlertConfiguration.Subscription(AlertConfiguration.Header.create(identity,
                AlertChannelPolicy.Deployment.ON_PREM, COMPLETED, "operator"), saved.name(), saved.match(), true,
                List.of(new AlertConfiguration.RouteChannel("webhook", List.of(foreignReceiver), MessageSettings.empty())),
                saved.groupBy(), saved.grouping(), saved.inhibition());
        assertThat(freeze(op(List.of(receiver, foreign)), EVENT)).isEmpty();
    }

    @Test void aMissingReceiverOrChangedChannelCannotRedirectTheOriginalSubscription() {
        var receiver = receiver("receiver", "https://hooks.example.test/events");
        var saved = subscription("route", receiver, Set.of("validation.succeeded"), Set.of(), EVENT.resource());
        assertThat(freeze(op(List.of(saved)), EVENT)).isEmpty();
        var wrongChannel = new AlertConfiguration.Subscription(saved.header(), saved.name(), saved.match(), true,
                List.of(new AlertConfiguration.RouteChannel("email", List.of(receiver.header().identity()), MessageSettings.empty())),
                saved.groupBy(), saved.grouping(), saved.inhibition());
        assertThat(freeze(op(List.of(receiver, wrongChannel)), EVENT)).isEmpty();
    }

    private static List<AlertIntent.Record> freeze(AlertStore.Planning view, AlertIntent.ValidationSuccess event) {
        return ValidationEventPlanner.freeze(view, event, null, CLOCK, AlertRetentionPolicy.defaults(AlertChannelPolicy.Deployment.ON_PREM));
    }

    private static AlertStore.Planning op(List<AlertConfiguration.Definition> definitions) {
        return view(new AlertStore.Host(SCOPE, setup(), AlertChannelPolicy.Deployment.ON_PREM, () -> { }), definitions);
    }

    private static AlertStore.Host cloud(Set<AlertChannelPolicy.Capability> channels) {
        return new AlertStore.Host(SCOPE, setup(), AlertChannelPolicy.Deployment.CLOUD_MANAGED, () -> { },
                new AlertIntent.SystemRoute("managed-route", "binding", 1), new AlertIntent.SdkTarget("target", "cluster", "binding"),
                ignored -> java.util.Optional.empty(), channels);
    }

    private static StorageSetupScope setup() { return new StorageSetupScope("cluster", "installation", "setup", 1); }

    private static AlertStore.Planning view(AlertStore.Host host, List<AlertConfiguration.Definition> definitions) {
        return new AlertStore.Planning(new AlertStore.PlanVersion(1, 1), host, definitions,
                List.of(), List.of(), Map.of(), Map.of(), Map.of(), Set.of());
    }

    private static AlertReceiver receiver(String id, String endpoint) {
        var identity = AlertConfiguration.Identity.create(AlertConfiguration.Kind.RECEIVER, SCOPE, id);
        var transport = AlertReceiver.Webhook.fromEndpoint(URI.create(endpoint), AlertReceiver.Authentication.NONE, null, AlertReceiver.Trust.SYSTEM);
        return new AlertReceiver(AlertConfiguration.Header.create(identity, AlertChannelPolicy.Deployment.ON_PREM, COMPLETED, "operator"),
                id, true, 1, transport, AlertReceiver.CredentialReference.create(identity, AlertReceiver.authenticationIdentity(transport)));
    }

    private static AlertConfiguration.Subscription subscription(String id, AlertReceiver receiver, Set<String> types,
            Set<AlarmSeverity> severities, AlarmKey.Resource resource) {
        var identity = AlertConfiguration.Identity.create(AlertConfiguration.Kind.SUBSCRIPTION, SCOPE, id);
        return new AlertConfiguration.Subscription(AlertConfiguration.Header.create(identity, AlertChannelPolicy.Deployment.ON_PREM, COMPLETED, "operator"),
                id, new AlertConfiguration.Match(new AlertConfiguration.Resources(Set.of(resource.kind()), false, Set.of(resource)), types, severities),
                true, List.of(new AlertConfiguration.RouteChannel(receiver.transport().channelType(), List.of(receiver.header().identity()), MessageSettings.empty())), Set.of(),
                new AlertGroupingClock.Policy(Duration.ZERO, Duration.ofSeconds(1), Duration.ofHours(1)), List.of());
    }
}
