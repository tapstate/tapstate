package io.tapstate.app;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.tapstate.core.alerting.*;
import io.tapstate.spi.alerting.NotificationChannel;
import java.net.URI;
import java.time.Instant;
import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.*;

class CloudAlertEventWireTest {
    @Test void episodeIdentityIsIndependentOfTheFrozenBatchNumber() throws Exception {
        var scope=new AlarmKey.Scope("organization","cluster-a");
        var alarm=new AlarmKey(scope,new AlarmKey.Resource("pipeline","orders","1"),"pipeline.failed","rule");
        var key=new DeliveryKey(new DeliveryKey.NotificationRound(scope,"group-a","7","route","route-binding",DeliveryKey.Kind.FAULT,3),"cloud-sdk","receiver","cluster-a");
        var destination=new NotificationChannel.Destination(scope,"cloud-sdk","receiver","cluster-a","binding");
        var bytes=CloudAlertEventWire.encode(URI.create("https://cloud.example.test"),destination,key,alarm,Instant.EPOCH,AlarmSeverity.MAJOR,"pipeline.failed",false,17L);
        var encoded=new ObjectMapper().readTree(bytes);
        assertThat(encoded.path("payload").path("episode").asLong()).isEqualTo(17);
        assertThat(encoded.path("payload").path("subjectIncarnation").asText()).isEqualTo("7");
        assertThat(encoded.path("severity").asText()).isEqualTo("CRITICAL");
        assertThat(encoded.path("dedupeKey").asText()).isEqualTo(CloudAlertEventWire.dedupe(URI.create("https://cloud.example.test"),destination,key));
    }
    @Test void recoveryKeepsTheOriginalEpisodeAndMapsOnlyTheCloudEventSeverity() throws Exception {
        var scope=new AlarmKey.Scope("organization","cluster-a");var alarm=new AlarmKey(scope,new AlarmKey.Resource("pipeline","orders","1"),"pipeline.failed","rule");
        var key=new DeliveryKey(new DeliveryKey.NotificationRound(scope,"group-a","8","route","route-binding",DeliveryKey.Kind.RECOVERY,4),"cloud-sdk","receiver","cluster-a");
        var destination=new NotificationChannel.Destination(scope,"cloud-sdk","receiver","cluster-a","binding");
        var encoded=new ObjectMapper().readTree(CloudAlertEventWire.encode(URI.create("https://cloud.example.test"),destination,key,alarm,Instant.EPOCH,AlarmSeverity.MAJOR,"pipeline.failed",true,17L));
        assertThat(encoded.path("severity").asText()).isEqualTo("INFO");assertThat(encoded.path("payload").path("originalSeverity").asText()).isEqualTo("MAJOR");assertThat(encoded.path("payload").path("episode").asLong()).isEqualTo(17);assertThat(encoded.path("payload").path("recoverySummary").asBoolean()).isTrue();
    }
    @Test void approvedFaultFieldsRemainFrozenAndDoNotChangeTheDeliveryKey() throws Exception {
        var scope=new AlarmKey.Scope("organization","cluster-a");
        var alarm=new AlarmKey(scope,new AlarmKey.Resource("validation-task","task-key","generation"),"validation.failed","rule");
        var key=new DeliveryKey(new DeliveryKey.NotificationRound(scope,"group-a","7","route","binding",DeliveryKey.Kind.FAULT,3),"cloud-sdk","receiver","cluster-a");
        var destination=new NotificationChannel.Destination(scope,"cloud-sdk","receiver","cluster-a","binding");
        var fields=new AlertIntent.BusinessFields("validation.failed",java.util.Map.of("pipelineId","orders","taskId","daily-check","errorCode","TS0300015"));
        var origin=URI.create("https://cloud.example.test");
        var original=CloudAlertEventWire.encode(origin,destination,key,alarm,Instant.EPOCH,AlarmSeverity.MAJOR,"Validation failed",false,17L);
        var enriched=CloudAlertEventWire.encode(origin,destination,key,alarm,Instant.EPOCH,AlarmSeverity.MAJOR,"Validation failed",false,17L,fields);
        var before=new ObjectMapper().readTree(original);var after=new ObjectMapper().readTree(enriched);
        assertThat(after.path("dedupeKey")).isEqualTo(before.path("dedupeKey"));
        assertThat(after.path("payload").path("pipelineId").asText()).isEqualTo("orders");
        assertThat(after.path("payload").path("taskId").asText()).isEqualTo("daily-check");
        assertThat(after.path("payload").path("errorCode").asText()).isEqualTo("TS0300015");
        assertThat(after.path("payload").has("runId")).isFalse();
        assertThat(enriched).isEqualTo(CloudAlertEventWire.encode(origin,destination,key,alarm,Instant.EPOCH,
                AlarmSeverity.MAJOR,"Validation failed",false,17L,fields));
    }

    @Test void validationSuccessHasItsExactTypeOriginalTimeAndStableEventIdentity() throws Exception {
        var scope=new AlarmKey.Scope("organization","cluster-a");
        var key=new DeliveryKey(new DeliveryKey.NotificationRound(scope,"original-run","original-command","route","binding",DeliveryKey.Kind.EVENT,1),
                "cloud-sdk","receiver","cluster-a");
        var destination=new NotificationChannel.Destination(scope,"cloud-sdk","receiver","cluster-a","binding");
        var fields=new AlertIntent.BusinessFields("validation.succeeded",java.util.Map.of("pipelineId","orders","taskId","check","runId","run-1"));
        var at=Instant.parse("2026-12-05T00:00:00.123456789Z");var origin=URI.create("https://cloud.example.test");
        var bytes=CloudAlertEventWire.encodeValidationSuccess(origin,destination,key,at,fields);
        var value=new ObjectMapper().readTree(bytes);
        assertThat(value.path("type").asText()).isEqualTo("cluster.validation.succeeded");
        assertThat(value.path("severity").asText()).isEqualTo("INFO");
        assertThat(value.path("occurredAt").asText()).isEqualTo(at.toString());
        assertThat(value.path("payload").path("runId").asText()).isEqualTo("run-1");
        assertThat(value.path("payload").has("episode")).isFalse();
        assertThat(value.path("payload").has("errorCode")).isFalse();
        assertThat(value.path("dedupeKey").asText()).isEqualTo(CloudAlertEventWire.dedupe(origin,destination,key));
        assertThat(bytes).isEqualTo(CloudAlertEventWire.encodeValidationSuccess(origin,destination,key,at,fields));
    }

    @Test void managedTargetBindingIncludesTheTrustedControlOriginAndOriginalDeployment() {
        var scope=new AlarmKey.Scope("organization","cluster-a");var setup=new io.tapstate.spi.store.StorageSetupScope("cluster-a","installation","operation",1);var origin=URI.create("https://cloud.example.test");var binding=AlertNotificationPlanner.managedBinding(origin,scope,setup);
        assertThat(AlertNotificationPlanner.managedBinding(origin,scope,setup)).isEqualTo(binding);
        assertThat(AlertNotificationPlanner.managedBinding(URI.create("https://another.example.test"),scope,setup)).isNotEqualTo(binding);
        assertThat(AlertNotificationPlanner.managedBinding(origin,scope,new io.tapstate.spi.store.StorageSetupScope("cluster-a","installation","replacement",2))).isNotEqualTo(binding);
        assertThat(AlertNotificationPlanner.managedBinding(origin,new AlarmKey.Scope("another-organization","cluster-a"),setup)).isNotEqualTo(binding);
    }

}
