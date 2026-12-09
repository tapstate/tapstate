package io.tapstate.app;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.tapstate.core.alerting.AlarmKey;
import io.tapstate.core.alerting.AlarmSeverity;
import io.tapstate.core.alerting.AlertIntent;
import io.tapstate.core.alerting.DeliveryKey;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.alerting.NotificationChannel;
import java.net.URI;
import java.time.Instant;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.test.util.ReflectionTestUtils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Identity and payload validation execute locally before the SDK can open a transport. */
class ValidationCloudEnvelopeTest {
    private static final AlarmKey.Scope SCOPE = new AlarmKey.Scope("organization", "cluster");
    private static final URI ORIGIN = URI.create("https://cloud.example.test");
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final AlertIntent.BusinessFields SUCCESS = new AlertIntent.BusinessFields("validation.succeeded",
            Map.of("pipelineId", "flow", "taskId", "task", "runId", "run"));

    @ParameterizedTest
    @ValueSource(strings = {"type", "kind", "scope", "destination-channel", "key-channel", "receiver", "target"})
    void successEnvelopeRejectsEveryForeignBindingDimension(String mismatch) {
        var scope = mismatch.equals("scope") ? new AlarmKey.Scope("other", "cluster") : SCOPE;
        String destinationChannel = mismatch.equals("destination-channel") ? "webhook" : "cloud-sdk";
        var destination = new NotificationChannel.Destination(scope, destinationChannel, "receiver", "cluster", "binding");
        var key = key(mismatch.equals("kind") ? DeliveryKey.Kind.FAULT : DeliveryKey.Kind.EVENT,
                mismatch.equals("key-channel") ? "webhook" : "cloud-sdk",
                mismatch.equals("receiver") ? "another-receiver" : "receiver",
                mismatch.equals("target") ? "another-cluster" : "cluster");
        var fields = mismatch.equals("type") ? new AlertIntent.BusinessFields("validation.failed",
                Map.of("pipelineId", "flow", "taskId", "task", "errorCode", "TS0300015")) : SUCCESS;
        assertThatThrownBy(() -> CloudAlertEventWire.encodeValidationSuccess(ORIGIN, destination, key, Instant.EPOCH, fields))
                .isInstanceOfSatisfying(TapstateException.class, failure -> assertThat(failure.args())
                        .containsEntry("field", "validationSuccessBinding"));
    }

    @Test void aFaultCannotCarrySuccessBusinessFieldsOrAnInvalidEpisode() {
        var destination = new NotificationChannel.Destination(SCOPE, "cloud-sdk", "receiver", "cluster", "binding");
        var key = key(DeliveryKey.Kind.FAULT, "cloud-sdk", "receiver", "cluster");
        var alarm = new AlarmKey(SCOPE, new AlarmKey.Resource("validation-task", "task", "generation"), "validation.failed", "rule");
        assertThatThrownBy(() -> CloudAlertEventWire.encode(ORIGIN, destination, key, alarm, Instant.EPOCH,
                AlarmSeverity.MAJOR, "Validation failed", false, 1L, SUCCESS))
                .isInstanceOfSatisfying(TapstateException.class, failure -> assertThat(failure.args()).containsEntry("field", "businessFields"));
        assertThatThrownBy(() -> CloudAlertEventWire.encode(ORIGIN, destination, key, alarm, Instant.EPOCH,
                AlarmSeverity.MAJOR, "Validation failed", false, 0L))
                .isInstanceOfSatisfying(TapstateException.class, failure -> assertThat(failure.args()).containsEntry("field", "episode"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"type", "severity", "payload-kind", "payload-size", "alarm-type", "number", "blank", "long", "control", "surrogate"})
    void sdkRejectsMalformedIndependentSuccessBeforeDispatch(String mismatch) throws Exception {
        var destination = new NotificationChannel.Destination(SCOPE, "cloud-sdk", "receiver", "cluster", "binding");
        var bytes = CloudAlertEventWire.encodeValidationSuccess(ORIGIN, destination,
                key(DeliveryKey.Kind.EVENT, "cloud-sdk", "receiver", "cluster"), Instant.EPOCH, SUCCESS);
        var event = (ObjectNode) JSON.readTree(bytes);
        var payload = (ObjectNode) event.path("payload");
        switch (mismatch) {
            case "type" -> event.put("type", "cluster.validation.similar-success");
            case "severity" -> event.put("severity", "WARNING");
            case "payload-kind" -> event.put("payload", "not-an-object");
            case "payload-size" -> payload.put("unexpected", "extra");
            case "alarm-type" -> payload.put("alarmTypeId", "validation.failed");
            case "number" -> payload.put("pipelineId", 7);
            case "blank" -> payload.put("taskId", "  ");
            case "long" -> payload.put("runId", "x".repeat(513));
            case "control" -> payload.put("runId", "run\nidentifier");
            case "surrogate" -> payload.put("runId", String.valueOf((char) 0xd800));
            default -> throw new AssertionError(mismatch);
        }
        byte[] rejected = JSON.writeValueAsBytes(event);
        assertThatThrownBy(() -> ReflectionTestUtils.invokeMethod(CloudAlertSdkChannel.class, "decodeEvent", rejected))
                .isInstanceOfSatisfying(TapstateException.class, failure -> assertThat(failure.args()).containsEntry("field", "eventPayload"));
    }

    @Test void sdkKeepsALegalLongSuccessIdentifierWithoutInventingAFaultEnvelope() throws Exception {
        var destination = new NotificationChannel.Destination(SCOPE, "cloud-sdk", "receiver", "cluster", "binding");
        var fields = new AlertIntent.BusinessFields("validation.succeeded", Map.of("pipelineId", "flow", "taskId", "t".repeat(512), "runId", "run"));
        var bytes = CloudAlertEventWire.encodeValidationSuccess(ORIGIN, destination,
                key(DeliveryKey.Kind.EVENT, "cloud-sdk", "receiver", "cluster"), Instant.EPOCH, fields);
        io.tapstate.cloud.sdk.model.ClusterEventRequest decoded = ReflectionTestUtils.invokeMethod(CloudAlertSdkChannel.class, "decodeEvent", bytes);
        assertThat(decoded.getType()).isEqualTo("cluster.validation.succeeded");
        assertThat(decoded.getPayload()).containsEntry("taskId", "t".repeat(512));
    }

    private static DeliveryKey key(DeliveryKey.Kind kind, String channel, String receiver, String target) {
        return new DeliveryKey(new DeliveryKey.NotificationRound(SCOPE, "original", "original-command", "route", "binding", kind, 1),
                channel, receiver, target);
    }
}
