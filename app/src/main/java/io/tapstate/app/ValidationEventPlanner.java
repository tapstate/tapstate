package io.tapstate.app;

import io.tapstate.adapters.alerting.EmailMime;
import io.tapstate.adapters.alerting.NotificationRenderer;
import io.tapstate.core.alerting.*;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.alerting.NotificationChannel;
import io.tapstate.spi.store.AlertStore;

import java.net.URI;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Freezes one original success against an already authorized complete CONFIG planning snapshot. */
final class ValidationEventPlanner {
    static final int MAX_TARGETS = 1000;
    private static final String SUBJECT_INCARNATION = "validation-success-v1";

    private record Target(String channel, String receiver, String target) { }
    private record Destination(AlertIntent.Route route, AlertIntent.Target target, String channel, String receiver,
                               String targetId, MessageSettings messages, long settingsRevision) { }

    private ValidationEventPlanner() { }

    static List<AlertIntent.Record> freeze(AlertStore.Planning view, AlertIntent.ValidationSuccess event,
            URI cloudOrigin, Clock clock, AlertRetentionPolicy retention) {
        Objects.requireNonNull(view);
        Objects.requireNonNull(event);
        Objects.requireNonNull(clock);
        Objects.requireNonNull(retention);
        if (retention.deployment() != view.host().deployment()) throw invalid("validation-event-profile");
        if (view.isolatedRecords()) throw invalid("validation-event-incomplete-snapshot");
        var now = clock.instant();
        var destinations = view.host().deployment() == AlertChannelPolicy.Deployment.CLOUD_MANAGED
                ? managed(view.host(), cloudOrigin) : configured(view, event, now);
        var renderer = new NotificationRenderer();
        return destinations.stream().map(destination ->
                freeze(view.host(), event, destination, cloudOrigin, now, retention, renderer)).toList();
    }

    private static List<Destination> managed(AlertStore.Host host, URI cloudOrigin) {
        if (cloudOrigin == null || !"https".equalsIgnoreCase(cloudOrigin.getScheme()) || cloudOrigin.getHost() == null
                || cloudOrigin.getUserInfo() != null || host.managedRoute() == null || host.managedTarget() == null
                || !host.availableChannels().contains(AlertChannelPolicy.CLOUD_EVENTS)) return List.of();
        var target = host.managedTarget();
        return List.of(new Destination(host.managedRoute(), target, AlertChannelPolicy.CLOUD_EVENTS.typeId(),
                target.incarnation(), target.logicalTargetId(), MessageSettings.empty(), 1));
    }

    private static List<Destination> configured(AlertStore.Planning view, AlertIntent.ValidationSuccess event, Instant now) {
        var scope = view.host().scope();
        for (var definition : view.definitions()) {
            if (definition instanceof AlertConfiguration.Silence silence && event.silencedBy(scope, silence, now)) return List.of();
        }
        var receivers = new LinkedHashMap<AlertConfiguration.Identity, AlertReceiver>();
        view.definitions().stream().filter(AlertReceiver.class::isInstance).map(AlertReceiver.class::cast)
                .filter(receiver -> receiver.header().active() && receiver.enabled() && receiver.header().identity().scope().equals(scope))
                .forEach(receiver -> receivers.put(receiver.header().identity(), receiver));
        var subscriptions = view.definitions().stream().filter(AlertConfiguration.Subscription.class::isInstance)
                .map(AlertConfiguration.Subscription.class::cast)
                .filter(route -> route.bindingRevision() > 0 && route.header().identity().scope().equals(scope) && event.matches(route))
                .sorted(Comparator.comparing((AlertConfiguration.Subscription route) -> route.header().identity().id())
                        .thenComparing(route -> route.header().identity().incarnation())).toList();
        var destinations = new LinkedHashMap<Target, Destination>();
        for (var route : subscriptions) {
            for (var channel : route.channels()) {
                for (var receiverId : channel.receivers()) {
                    var receiver = receivers.get(receiverId);
                    if (receiver == null || !channel.channelType().equals(receiver.transport().channelType())
                            || !installed(view.host(), receiver.transport())) continue;
                    var target = AlertIntent.ReceiverTarget.capture(receiver);
                    var targets = AlertTargetIdentity.domains(scope, target.transport()).keySet().stream().sorted().toList();
                    for (String id : targets) {
                        var identity = new Target(channel.channelType(), receiverId.incarnation(), id);
                        destinations.putIfAbsent(identity, new Destination(
                                new AlertIntent.ConfiguredRoute(route.header().identity(), route.bindingRevision()), target,
                                channel.channelType(), receiverId.incarnation(), id, channel.messages(), route.header().revision()));
                        if (destinations.size() > MAX_TARGETS) throw invalid("validation-event-targets");
                    }
                }
            }
        }
        return List.copyOf(destinations.values());
    }

    private static boolean installed(AlertStore.Host host, AlertReceiver.Transport transport) {
        return !(transport instanceof AlertReceiver.HttpsJson generic)
                || host.availableChannels().contains(new AlertChannelPolicy.Capability(
                        generic.channelType(), generic.transportVersion(), AlertChannelPolicy.Family.OP_EXTERNAL));
    }

    private static AlertIntent.Record freeze(AlertStore.Host host, AlertIntent.ValidationSuccess event,
            Destination destination, URI cloudOrigin, Instant now, AlertRetentionPolicy retention, NotificationRenderer renderer) {
        var key = new DeliveryKey(new DeliveryKey.NotificationRound(host.scope(), event.originalKey(), SUBJECT_INCARNATION,
                destination.route().id(), destination.route().incarnation(), DeliveryKey.Kind.EVENT, 1),
                destination.channel(), destination.receiver(), destination.targetId());
        var identity = new AlertIntent.Business(key);
        boolean cloud = host.deployment() == AlertChannelPolicy.Deployment.CLOUD_MANAGED;
        var capability = cloud ? AlertChannelPolicy.CLOUD_EVENTS : new AlertChannelPolicy.Capability(
                destination.channel(), 1, AlertChannelPolicy.Family.OP_EXTERNAL);
        var retry = cloud ? new ChannelRetryPolicy(1, 0, List.of(), Duration.ofDays(1), Duration.ofSeconds(30))
                : destination.channel().equals("email") ? ChannelRetryPolicy.emailDefaults() : ChannelRetryPolicy.webhookDefaults();
        var deadline = now.plus(retry.maximumAge());
        byte[] bytes;
        if (cloud) {
            var target = (AlertIntent.SdkTarget) destination.target();
            var address = new NotificationChannel.Destination(host.scope(), destination.channel(), destination.receiver(),
                    destination.targetId(), target.clusterBinding());
            bytes = CloudAlertEventWire.encodeValidationSuccess(cloudOrigin, address, key, event.completedAt(), event.fields());
        } else {
            var rendered = renderer.renderValidationSuccess(host.scope(), identity.deliveryId(), 1, now,
                    event.completedAt(), event.fields(), destination.messages());
            bytes = rendered.successful() ? content(destination, identity.deliveryId(), now, rendered.snapshot()) : null;
        }
        var payload = bytes == null ? null : new AlertIntent.Payload(bytes);
        var template = new AlertIntent.Template("validation-success", 1, destination.settingsRevision(), "en", destination.messages());
        var frozen = new AlertIntent.Frozen(identity, capability, destination.route(), destination.target(),
                new AlertIntent.Content(destination.channel().equals("email") ? "message/rfc822" : "application/json",
                        payload == null ? null : payload.sha256(), template, payload == null),
                List.of(), retry, AlertIntent.Policy.capture(retention), now, deadline, null, event);
        var retained = DeliveryRetention.begin(retention, cloud ? DeliveryRetention.Kind.CLOUD_SDK : DeliveryRetention.Kind.OP_EXTERNAL,
                now, deadline);
        if (payload == null) retained = retained.stop(now, now);
        return new AlertIntent.Record(frozen, new AlertIntent.State(AlertOwnership.unclaimed(), 0, payload == null,
                payload == null ? AlertIntent.StopReason.RENDER_FAILED : null, payload == null ? null : now, 0,
                List.of(), DeliveryEvidence.Outcome.NOT_ATTEMPTED, AlertIntent.Retained.capture(retained),
                payload, null, null, null, null));
    }

    private static byte[] content(Destination destination, String deliveryId, Instant now, NotificationRenderer.Snapshot snapshot) {
        if (destination.target() instanceof AlertIntent.ReceiverTarget receiver
                && receiver.transport() instanceof AlertReceiver.Email email) {
            var mime = EmailMime.freeze(deliveryId, now, email.from(), destination.targetId(), snapshot);
            return mime.successful() ? mime.bytes() : null;
        }
        return snapshot.webhook();
    }

    private static TapstateException invalid(String field) {
        return new TapstateException(AlertError.INVALID_CONFIGURATION, Map.of("field", field, "reason", "invalid-validation-event"), null);
    }
}
