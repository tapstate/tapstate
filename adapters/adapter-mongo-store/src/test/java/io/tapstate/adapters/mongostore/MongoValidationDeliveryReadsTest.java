package io.tapstate.adapters.mongostore;

import com.mongodb.client.ClientSession;
import com.mongodb.client.FindIterable;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import io.tapstate.core.alerting.AlarmKey;
import io.tapstate.core.alerting.AlertChannelPolicy;
import io.tapstate.core.alerting.AlertIntent;
import io.tapstate.core.alerting.AlertRetentionPolicy;
import io.tapstate.core.alerting.BuiltinAlarmTypes;
import io.tapstate.core.alerting.ChannelRetryPolicy;
import io.tapstate.core.alerting.DeliveryEvidence.Outcome;
import io.tapstate.core.alerting.DeliveryKey;
import io.tapstate.core.alerting.MessageSettings;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.AlertStore.ReadAccess;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static io.tapstate.adapters.mongostore.AlertDeliveryFixtures.AT;
import static io.tapstate.adapters.mongostore.AlertDeliveryFixtures.SCOPE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class MongoValidationDeliveryReadsTest {
    private static final ReadAccess ALL = new ReadAccess(true, Set.of(), () -> {});

    @Test void aStoredSuccessRequiresPermissionForItsOriginalTaskGeneration() {
        var event = success();
        var stored = record(event);
        var row = MongoAlertDeliveryCodec.write(stored, 3);
        var fixture = new Fixture(AT, List.of(row));
        String id = stored.frozen().identity().deliveryId();
        var original = allowed(event.resource());
        var replacement = allowed(new AlarmKey.Resource(event.resource().kind(), event.resource().id(),
                "76ac3514-8e5f-450b-afe6-e6e49421fce1"));
        assertThat(fixture.reads.delivery(fixture.session, id, original)).hasValueSatisfying(value -> {
            assertThat(value.revision()).isEqualTo(3);
            assertThat(value.value()).isEqualTo(stored);
        });
        assertThat(fixture.reads.delivery(fixture.session, id, replacement)).isEmpty();
        assertThat(fixture.reads.deliveries(fixture.session, null, 10, "cloud-sdk", Outcome.NOT_ATTEMPTED, original).rows()).hasSize(1);
        assertThat(fixture.reads.deliveries(fixture.session, null, 10, "cloud-sdk", Outcome.NOT_ATTEMPTED, replacement).rows()).isEmpty();
        assertThat(fixture.reads.deliveries(fixture.session, null, 10, "webhook", null, ALL).rows()).isEmpty();
        assertThat(fixture.reads.deliveries(fixture.session, null, 10, null, Outcome.ACCEPTED, ALL).rows()).isEmpty();
    }

    @Test void aReadPageIsolatesUnknownRecordsWithoutDiscardingTheValidSuccess() {
        var stored = record(success());
        var row = MongoAlertDeliveryCodec.write(stored, 3);
        var unsupported = new Document(row).append("formatVersion", 90);
        var fixture = new Fixture(AT, List.of(unsupported, row, unsupported));
        var page = fixture.reads.deliveries(fixture.session, "previous", 2, null, null, ALL);
        assertThat(page.isolatedRecords()).isTrue();
        assertThat(page.nextId()).isEqualTo(stored.frozen().identity().deliveryId());
        assertThat(page.rows()).singleElement().satisfies(value -> assertThat(value.value()).isEqualTo(stored));
    }

    @Test void expiredSuccessRemainsHiddenEvenForUnrestrictedReaders() {
        var stored = record(success());
        var fixture = new Fixture(stored.state().retained().resultUntil(), List.of(MongoAlertDeliveryCodec.write(stored, 1)));
        assertThat(fixture.reads.delivery(fixture.session, stored.frozen().identity().deliveryId(), ALL)).isEmpty();
        assertThat(fixture.reads.deliveries(fixture.session, null, 1, null, null, ALL).rows()).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(strings = {"no-id", "test-purpose", "no-frozen", "no-event", "no-fields", "wrong-event"})
    void formatFourIsRecognizedOnlyForItsTypedBusinessEnvelope(String change) {
        var row = MongoAlertDeliveryCodec.write(record(success()), 1);
        assertThat(MongoAlertEnvelopeSupport.intent(row)).isTrue();
        var frozen = row.get("frozen", Document.class);
        var event = frozen.get("validationSuccess", Document.class);
        switch (change) {
            case "no-id" -> row.remove("_id");
            case "test-purpose" -> row.get("_id", Document.class).put("purpose", "channel-test");
            case "no-frozen" -> row.remove("frozen");
            case "no-event" -> frozen.remove("validationSuccess");
            case "no-fields" -> event.remove("fields");
            case "wrong-event" -> event.get("fields", Document.class).put("typeId", "validation.failed");
            default -> throw new AssertionError(change);
        }
        assertThat(MongoAlertEnvelopeSupport.intent(row)).isFalse();
        var fixture = new Fixture(AT, List.of(row));
        var page = fixture.reads.deliveries(fixture.session, null, 1, null, null, ALL);
        assertThat(page.isolatedRecords()).isTrue();
        assertThat(page.rows()).isEmpty();
    }

    @Test void storageCannotDecodeAValidationSuccessUnderAnOlderEnvelopeOrWithAnInvalidGeneration() {
        var stored = record(success());
        var old = MongoAlertDeliveryCodec.write(stored, 1).append("formatVersion", 1);
        assertThatThrownBy(() -> MongoAlertDeliveryCodec.read(stored.frozen().identity(), old)).isInstanceOf(TapstateException.class);
        var malformed = MongoAlertDeliveryCodec.write(stored, 1);
        malformed.get("frozen", Document.class).get("validationSuccess", Document.class).put("taskGeneration", "no-generation");
        assertThatThrownBy(() -> MongoAlertDeliveryCodec.read(stored.frozen().identity(), malformed)).isInstanceOf(TapstateException.class);
    }

    private static ReadAccess allowed(AlarmKey.Resource resource) {
        return new ReadAccess(false, Set.of(resource), () -> {});
    }

    private static AlertIntent.ValidationSuccess success() {
        var fields = new AlertIntent.BusinessFields(BuiltinAlarmTypes.VALIDATION_SUCCEEDED, Map.of(
                "pipelineId", "pipeline", "taskId", "task", "runId", "run"));
        return new AlertIntent.ValidationSuccess("a".repeat(64), AT, fields,
                UUID.fromString("bee3b47b-54ad-4ee8-aacd-017068971e37"));
    }

    private static AlertIntent.Record record(AlertIntent.ValidationSuccess event) {
        var route = new AlertIntent.SystemRoute("managed", "managed-binding", 1);
        var target = new AlertIntent.SdkTarget("managed-target", SCOPE.clusterId(), "managed-binding");
        var round = new DeliveryKey.NotificationRound(SCOPE, event.originalKey(), "validation-success-v1",
                route.id(), route.incarnation(), DeliveryKey.Kind.EVENT, 1);
        var identity = new AlertIntent.Business(new DeliveryKey(round, "cloud-sdk", target.incarnation(), target.logicalTargetId()));
        var payload = new AlertIntent.Payload(new byte[]{1, 2, 3});
        var template = new AlertIntent.Template("validation-success", 1, 1, "en", MessageSettings.empty());
        var frozen = new AlertIntent.Frozen(identity, AlertChannelPolicy.CLOUD_EVENTS, route, target,
                new AlertIntent.Content("application/json", payload.sha256(), template, false), List.of(),
                ChannelRetryPolicy.singleAttempt(Duration.ofSeconds(300), Duration.ofSeconds(30)),
                AlertIntent.Policy.capture(AlertRetentionPolicy.defaults(AlertChannelPolicy.Deployment.CLOUD_MANAGED)),
                AT, AT.plusSeconds(300), null, event);
        return AlertDeliveryFixtures.initial(frozen, payload, null);
    }

    @SuppressWarnings("unchecked")
    private static final class Fixture {
        final ClientSession session = mock(ClientSession.class);
        final MongoAlertReads reads;

        Fixture(Instant now, List<Document> rows) {
            MongoDatabase database = mock(MongoDatabase.class);
            MongoCollection<Document> intents = mock(MongoCollection.class);
            FindIterable<Document> results = mock(FindIterable.class);
            when(database.getCollection(SystemCollections.ALERT_DELIVERY_INTENTS.collectionName())).thenReturn(intents);
            when(intents.find(eq(session), any(Document.class))).thenReturn(results);
            when(results.hintString(any())).thenReturn(results);
            when(results.sort(any())).thenReturn(results);
            when(results.limit(anyInt())).thenReturn(results);
            when(results.first()).thenReturn(rows.getFirst());
            when(results.into(any())).thenAnswer(call -> {
                var output = call.<Collection<Document>>getArgument(0);
                output.addAll(rows);
                return output;
            });
            reads = new MongoAlertReads(database, SCOPE, null, Clock.fixed(now, ZoneOffset.UTC));
        }
    }
}
