package io.tapstate.adapters.mongostore;

import com.mongodb.client.ClientSession;
import com.mongodb.client.FindIterable;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import io.tapstate.core.alerting.AlarmKey;
import io.tapstate.core.alerting.AlertChannelPolicy.Deployment;
import io.tapstate.core.alerting.AlertConfiguration;
import io.tapstate.core.alerting.BuiltinAlarmTypes;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.StorageBinding;
import io.tapstate.spi.store.StorageBinding.Mode;
import io.tapstate.spi.store.StorageSetupScope;
import java.time.Instant;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class MongoValidationBuiltinEnrollmentTest {
    private static final Instant AT = Instant.parse("2026-04-05T06:07:08Z");
    private static final AlarmKey.Scope LOCAL = new AlarmKey.Scope("installation", "cluster");
    private static final AlarmKey.Scope CLOUD = new AlarmKey.Scope("organization", "cluster");

    @Test void opPreparationEnrollsOnlyTheTwoMissingBuiltinsUnderTheInstallation() {
        var fixture = new Fixture();
        var missing = fixture.missing(Mode.OP);
        assertThat(missing).extracting(AlertConfiguration.Rule::typeId)
                .containsExactlyInAnyOrder(BuiltinAlarmTypes.VALIDATION_FAILED, "cluster.engine-unavailable");
        assertThat(missing).allSatisfy(rule -> {
            assertThat(rule.header().identity().scope()).isEqualTo(LOCAL);
            assertThat(rule.header().deployment()).isEqualTo(Deployment.ON_PREM);
        });
        MongoAlertConfigurationStore.initializeRules(fixture.session, fixture.database, missing);
        var recorded = ArgumentCaptor.forClass(Document.class);
        verify(fixture.rules, times(2)).insertOne(eq(fixture.session), recorded.capture());
        assertThat(recorded.getAllValues()).extracting(row -> row.get("_id", Document.class).getString("id"))
                .containsExactlyInAnyOrder("builtin-validation.failed", "builtin-cluster.engine-unavailable");
    }

    @Test void cloudPreparationUsesRetainedAuthorityAndKeepsAnAlreadyEnrolledRule() {
        var fixture = new Fixture();
        var retained = saved(CLOUD, Deployment.CLOUD_MANAGED, "pipeline.failed");
        var existing = saved(CLOUD, Deployment.CLOUD_MANAGED, BuiltinAlarmTypes.VALIDATION_FAILED);
        fixture.originals = List.of(retained, existing);
        fixture.byId.put("builtin-validation.failed", existing);
        assertThat(fixture.missing(Mode.CLOUD)).singleElement().satisfies(rule -> {
            assertThat(rule.typeId()).isEqualTo("cluster.engine-unavailable");
            assertThat(rule.header().identity().scope()).isEqualTo(CLOUD);
            assertThat(rule.header().deployment()).isEqualTo(Deployment.CLOUD_MANAGED);
        });
        fixture.byId.put("builtin-cluster.engine-unavailable", saved(CLOUD, Deployment.CLOUD_MANAGED, "cluster.engine-unavailable"));
        var missing = fixture.missing(Mode.CLOUD);
        assertThat(missing).isEmpty();
        MongoAlertConfigurationStore.initializeRules(fixture.session, fixture.database, missing);
        verify(fixture.rules, never()).insertOne(any(ClientSession.class), any(Document.class));
    }

    @ParameterizedTest
    @ValueSource(strings = {"absent", "mixed", "over-budget", "malformed"})
    void cloudPreparationRequiresConsistentDecodableAuthority(String scenario) {
        var fixture = new Fixture();
        var retained = saved(CLOUD, Deployment.CLOUD_MANAGED, "pipeline.failed");
        fixture.originals = switch (scenario) {
            case "absent" -> List.of();
            case "mixed" -> List.of(retained, saved(new AlarmKey.Scope("foreign", "cluster"),
                    Deployment.CLOUD_MANAGED, "source.connection-failed"));
            case "over-budget" -> java.util.Collections.nCopies(12, retained);
            case "malformed" -> List.of(new Document(retained).append("formatVersion", 99));
            default -> throw new AssertionError(scenario);
        };
        assertThatThrownBy(() -> fixture.missing(Mode.CLOUD)).isInstanceOf(TapstateException.class);
        verify(fixture.rules, never()).insertOne(any(ClientSession.class), any(Document.class));
    }

    @ParameterizedTest
    @ValueSource(strings = {"foreign-creator", "foreign-deployment", "name-collision"})
    void preparationRejectsExistingDefinitionsThatConflictWithBuiltinIdentity(String conflict) {
        var fixture = new Fixture();
        switch (conflict) {
            case "foreign-creator" -> fixture.byId.put("builtin-validation.failed",
                    saved(LOCAL, Deployment.ON_PREM, BuiltinAlarmTypes.VALIDATION_FAILED).append("createdBy", "tenant"));
            case "foreign-deployment" -> fixture.byId.put("builtin-validation.failed",
                    saved(LOCAL, Deployment.CLOUD_MANAGED, BuiltinAlarmTypes.VALIDATION_FAILED));
            case "name-collision" -> fixture.collisions.put("Validation failed", new Document("_id", "tenant-rule"));
            default -> throw new AssertionError(conflict);
        }
        assertThatThrownBy(() -> fixture.missing(Mode.OP)).isInstanceOfSatisfying(TapstateException.class,
                error -> assertThat(error.args()).containsValue(conflict.equals("foreign-creator")
                        ? "format-or-identity" : "alert-rule-ownership"));
        verify(fixture.rules, never()).insertOne(any(ClientSession.class), any(Document.class));
    }

    @Test void initializerRefusesToClaimFreshInsertionWhenTheRuleAlreadyExists() {
        var fixture = new Fixture();
        var candidate = fixture.missing(Mode.OP).getFirst();
        fixture.byId.put(candidate.header().identity().id(), MongoAlertConfigurationCodec.write(candidate.enrolled(null), 0));
        assertThatThrownBy(() -> MongoAlertConfigurationStore.initializeRules(fixture.session, fixture.database, List.of(candidate)))
                .isInstanceOf(IllegalStateException.class);
        verify(fixture.rules, never()).insertOne(any(ClientSession.class), any(Document.class));
    }

    private static Document saved(AlarmKey.Scope scope, Deployment deployment, String type) {
        var rule = MongoAlertConfigurationStore.initialRules(scope, deployment, AT).stream()
                .filter(candidate -> candidate.typeId().equals(type)).findFirst().orElseThrow();
        return MongoAlertConfigurationCodec.write(rule.enrolled(null), 0);
    }

    @SuppressWarnings("unchecked")
    private static final class Fixture {
        final ClientSession session = mock(ClientSession.class);
        final MongoDatabase database = mock(MongoDatabase.class);
        final MongoCollection<Document> rules = mock(MongoCollection.class);
        final Map<String, Document> byId = new HashMap<>();
        final Map<String, Document> collisions = new HashMap<>();
        List<Document> originals = List.of();

        Fixture() {
            when(session.hasActiveTransaction()).thenReturn(true);
            when(database.getCollection(SystemCollections.ALERT_RULES.collectionName())).thenReturn(rules);
            when(rules.find(eq(session), any(Document.class))).thenAnswer(call -> {
                var filter = call.getArgument(1, Document.class);
                FindIterable<Document> query = mock(FindIterable.class);
                if (filter.containsKey("createdBy")) {
                    when(query.limit(anyInt())).thenReturn(query);
                    when(query.into(any())).thenAnswer(result -> {
                        var output = result.<Collection<Document>>getArgument(0);
                        output.addAll(originals);
                        return output;
                    });
                } else if (filter.containsKey("body.name")) {
                    when(query.projection(any())).thenReturn(query);
                    when(query.first()).thenReturn(collisions.get(filter.getString("body.name")));
                } else {
                    when(query.first()).thenReturn(byId.get(filter.get("_id", Document.class).getString("id")));
                }
                return query;
            });
        }

        List<AlertConfiguration.Rule> missing(Mode mode) {
            var setup = new StorageSetupScope("cluster", "installation", "configure", 1);
            var cache = new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB, "mongodb://example.invalid", "cache", null);
            var binding = new StorageBinding(setup, mode, 1, StorageBinding.defaultSourceId(mode), cache);
            return MongoAlertConfigurationStore.missingValidationRules(session, database, binding, AT);
        }
    }
}
