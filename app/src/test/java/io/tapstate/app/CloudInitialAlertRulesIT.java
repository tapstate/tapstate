package io.tapstate.app;

import com.mongodb.client.MongoClients;
import io.tapstate.adapters.mongostore.MongoConnectionSettings;
import io.tapstate.core.alerting.AlarmKey;
import io.tapstate.core.alerting.BuiltinAlarmTypes;
import io.tapstate.testsupport.RequiresDocker;
import java.time.Duration;
import java.util.ArrayList;
import java.util.UUID;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.utility.DockerImageName;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

@RequiresDocker
class CloudInitialAlertRulesIT {
    @Container static final MongoDBContainer MONGO = new MongoDBContainer(DockerImageName.parse("mongo:7.0"));

    @Test void aRetainedInitialConversationPreparationFinishesBeforeCloudConfirmation() {
        String database = "cloud_initial_history_" + UUID.randomUUID().toString().replace("-", "");
        var settings = new MongoConnectionSettings(MONGO.getReplicaSetUrl(database), null, Duration.ofSeconds(5));
        var properties = new CloudProperties();
        properties.setBaseUrl("https://cloud.example.test"); properties.setToken("fixture-machine-token");
        properties.setClusterId("initial-history-cluster"); properties.setAtlasUri(settings.uri());
        var cloud = CloudRuntimeSettings.resolve(properties);
        String operation = "a9c7faf0-c2a4-437a-a698-767c515e37ec";
        try (var observer = MongoClients.create(settings.uri())) {
            var target = observer.getDatabase(database);
            try (var original = io.tapstate.adapters.mongostore.MongoConfigurationBootstrap.prepareWithAlerts(settings,
                    cloud.clusterId(), "cloud-" + cloud.clusterId(), operation, 1,
                    new AlarmKey.Scope("organization", cloud.clusterId()),
                    io.tapstate.core.alerting.AlertChannelPolicy.Deployment.CLOUD_MANAGED)) {
                assertThat(original.drafts().conversations()).isPresent();
            }
            var schemas = target.getCollection("schema_migrations");
            var schema = schemas.find(new Document("_id", "config")).first();
            var marker = schema.get("builderConversations", Document.class);
            marker.put("phase", "PREPARING"); marker.put("cursor", 0);
            schemas.updateOne(new Document("_id", "config"),
                    new Document("$set", new Document("builderConversations", marker)));
            target.getCollection("ai_pipeline_bindings").drop();
            var bridge = mock(CloudSdkBridge.class);
            doAnswer(call -> {
                assertThat(schemas.find(new Document("_id", "config")).first()
                        .get("builderConversations", Document.class)).containsEntry("phase", "READY");
                return null;
            }).when(bridge).completeConfiguration(eq(operation), anyString());
            try (var initializer = new CloudConfigurationInitialization(settings, cloud, bridge, BootId.fresh());
                    var resumed = initializer.open()) {
                assertThat(resumed.drafts().conversations()).isPresent();
                verify(bridge).completeConfiguration(eq(operation), anyString());
                verify(bridge, never()).claimConfiguration(anyString(), anyString());
            }
        } finally {
            try (var observer = MongoClients.create(settings.uri())) { observer.getDatabase(database).drop(); }
        }
    }

    @Test void aNewCloudConfigurationContainsOnlyTheSupportedEnabledRules() {
        String database = "cloud_initial_alerts_" + UUID.randomUUID().toString().replace("-", "");
        var settings = new MongoConnectionSettings(MONGO.getReplicaSetUrl(database), null, Duration.ofSeconds(5));
        var properties = new CloudProperties();
        properties.setBaseUrl("https://cloud.example.test"); properties.setToken("fixture-machine-token");
        properties.setClusterId("initial-alert-cluster"); properties.setAtlasUri(settings.uri());
        var cloud = CloudRuntimeSettings.resolve(properties);
        var bridge = mock(CloudSdkBridge.class);
        var scope = new AlarmKey.Scope("initial-alert-organization", cloud.clusterId());
        when(bridge.alertScope()).thenReturn(java.util.Optional.of(scope));
        when(bridge.claimConfiguration(anyString(), anyString())).thenAnswer(call ->
                new CloudSdkBridge.ConfigurationInitialization(cloud.clusterId(), "a9c7faf0-c2a4-437a-a698-767c515e37ec", "CLAIMED", call.getArgument(1), true));
        try (var initializer = new CloudConfigurationInitialization(settings, cloud, bridge, BootId.fresh());
                var configuration = initializer.open(); var observer = MongoClients.create(settings.uri())) {
            var rows = observer.getDatabase(database).getCollection("alert_rules").find().into(new ArrayList<>());
            assertThat(rows).hasSize(10);
            assertThat(rows).extracting(row -> row.get("body", Document.class).getString("typeId"))
                    .containsExactlyInAnyOrderElementsOf(BuiltinAlarmTypes.catalog().types().stream().filter(type -> type.kind()==io.tapstate.core.alerting.AlarmTypeCatalog.Kind.STATEFUL).map(type -> type.id()).toList());
            for (var row : rows) {
                assertThat(row.get("_id", Document.class)).containsEntry("authorityId", scope.authorityId()).containsEntry("clusterId", scope.clusterId());
                assertThat(row.getString("deployment")).isEqualTo("CLOUD_MANAGED");
                assertThat(row.get("body", Document.class)).containsEntry("enabled", true);
                assertThat(row.getLong("recordRevision")).isEqualTo(1L);
            }
        } finally {
            try (var observer = MongoClients.create(settings.uri())) { observer.getDatabase(database).drop(); }
        }
    }
}
