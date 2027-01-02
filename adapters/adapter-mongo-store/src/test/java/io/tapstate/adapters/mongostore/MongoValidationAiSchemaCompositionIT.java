package io.tapstate.adapters.mongostore;

import io.tapstate.core.common.JsonWriter;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.model.SourceResource;
import io.tapstate.spi.store.*;
import io.tapstate.testsupport.RequiresDocker;
import java.util.*;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import static org.assertj.core.api.Assertions.*;

/** Real independent CONFIG/CACHE layouts; component loss never confers the other component's creation right. */
@RequiresDocker
class MongoValidationAiSchemaCompositionIT {
    @Container static final MongoDBContainer CONFIG=MongoValidationSchemaIT.CONFIG;
    @Container static final MongoDBContainer CACHE=MongoValidationSchemaIT.CACHE;
    private static final String OWNER=JsonWriter.write(List.of("cloud","organization","cluster"));
    private static final AiProviderSettingsStore.Settings SETTING=new AiProviderSettingsStore.Settings("openai-compatible","https://api.example/v1","model","private-fixture-key");

    @Test
    void existingStoreDoesNotCreateHistoryUntilOfflinePreparationAndRetainsItsFeatureLevel() {
        try (var f = new MongoValidationSchemaIT.Fixture(0, StorageBinding.Mode.OP, true)) {
            var legacy = f.configSchema();
            SystemCollections.AI_TURNS.on(f.configDb).drop();
            try (var old = MongoConfigurationDomain.open(f.settings, "cluster")) {
                assertThat(old.drafts().conversations()).isEmpty();
                assertThat(f.configDb.listCollectionNames().into(new ArrayList<>()))
                        .doesNotContain(SystemCollections.AI_TURNS.collectionName());
            }
            assertThat(MongoConfigurationDomain.enableBuilderConversations(f.settings, "cluster")).isTrue();
            assertThat(MongoConfigurationDomain.enableBuilderConversations(f.settings, "cluster")).isFalse();
            var enabled = f.configSchema();
            assertThat(MongoStartAdmissionSchema.baseVersion(enabled)).isEqualTo(MongoStartAdmissionSchema.baseVersion(legacy));
            assertThat(MongoStartAdmissionSchema.enabled(enabled)).isEqualTo(MongoStartAdmissionSchema.enabled(legacy));
            try (var reopened = MongoConfigurationDomain.open(f.settings, "cluster")) {
                assertThat(reopened.drafts().conversations()).isPresent();
            }
        }
    }

    @Test
    void interruptedConversationPreparationRechecksStoppedBusinessBeforeResuming() {
        try (var f = new MongoValidationSchemaIT.Fixture(0, StorageBinding.Mode.OP, true)) {
            var turns = SystemCollections.AI_TURNS.on(f.configDb);
            turns.insertOne(new Document("_id", "preparation-blocker"));
            assertThatThrownBy(() -> MongoConfigurationDomain.enableBuilderConversations(f.settings, "cluster"))
                    .isInstanceOfSatisfying(TapstateException.class, error ->
                            assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
            var interrupted = f.configSchema();
            var marker = interrupted.get(MongoAiConversationSchema.FIELD, Document.class);
            assertThat(marker).containsEntry("phase", "PREPARING").containsEntry("cursor", 2);
            turns.deleteOne(new Document("_id", "preparation-blocker"));

            try (var business = MongoConfigurationDomain.openForBusinessStartup(f.settings, "cluster")) {
                assertThat(business.drafts().conversations()).isEmpty();
                var claims = f.cache.workloadClaims(f.scope);
                var node = claims.acquire(f.nodeKey(), f.nodeOwner(), 1, java.time.Duration.ofMinutes(5)).claim();
                try {
                    assertThatThrownBy(() -> MongoConfigurationDomain.enableBuilderConversations(f.settings, "cluster"))
                            .isInstanceOfSatisfying(TapstateException.class, error ->
                                    assertThat(error.code()).isEqualTo(StoreError.INITIALIZATION_REFUSED));
                    assertThat(f.configSchema()).isEqualTo(interrupted);
                } finally {
                    assertThat(claims.release(node)).isTrue();
                }
            }
            assertThat(MongoConfigurationDomain.enableBuilderConversations(f.settings, "cluster")).isTrue();
            assertThat(f.configSchema().get(MongoAiConversationSchema.FIELD, Document.class))
                    .containsEntry("operationId", marker.getString("operationId")).containsEntry("phase", "READY");
            try (var reopened = MongoConfigurationDomain.openForBusinessStartup(f.settings, "cluster")) {
                assertThat(reopened.drafts().conversations()).isPresent();
            }
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void offlineStopCompletionPreservesTheFirstClearSwitchAndComponentVersion(boolean firstClear) {
        try (var f = new MongoValidationSchemaIT.Fixture(0, StorageBinding.Mode.CLOUD, true)) {
            if (firstClear) assertThat(MongoConfigurationDomain.enableFirstClearingStop(f.settings, "cluster")).isTrue();
            var before = f.configSchema();
            var cacheBefore = f.cacheSchema();
            assertThat(MongoConfigurationDomain.enableStopCompletion(f.settings, "cluster")).isTrue();
            assertThat(MongoConfigurationDomain.enableStopCompletion(f.settings, "cluster")).isFalse();
            assertThat(f.configSchema()).isEqualTo(new Document(before).append("installedVersion", 5).append("componentVersion", 2));
            assertThat(f.cacheSchema()).isEqualTo(cacheBefore);
            try (var reopened = MongoConfigurationDomain.open(f.settings, "cluster")) {
                assertThat(reopened.schemaVersion()).isEqualTo(5);
                assertThat(MongoFirstClearingStopSchema.enabled(f.configSchema(), "cluster")).isEqualTo(firstClear);
                assertThat(reopened.aiProviderSettings()).isNotNull();
            }
            if (!firstClear) {
                assertThat(MongoConfigurationDomain.enableFirstClearingStop(f.settings, "cluster")).isTrue();
                assertThat(f.configSchema()).containsEntry("installedVersion", 5).containsKey("firstClearingStop");
            }
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void firstValidationPreparationPreservesTheActivatedVersionFence(boolean offline) {
        try (var f = new MongoValidationSchemaIT.Fixture(offline ? 1 : 0, StorageBinding.Mode.CLOUD, true)) {
            assertThat(f.configSchema().getInteger("installedVersion")).isEqualTo(2);
            f.configuration.aiProviderSettings().put(OWNER, SETTING);
            var aiRow = SystemCollections.CONFIG_AI_PROVIDER_SETTINGS.on(f.configDb).find().first();
            assertThat(MongoConfigurationDomain.enableFirstClearingStop(f.settings, "cluster")).isTrue();
            assertThat(MongoConfigurationDomain.enableFirstClearingStop(f.settings, "cluster")).isFalse();
            var enablement = f.configSchema().get("firstClearingStop");
            assertThat(enablement).isNotNull();
            assertThat(f.configSchema()).containsEntry("installedVersion", 4).containsEntry("componentVersion", 2);

            if (offline) {
                var operation = UUID.randomUUID();
                try (var preparing = f.prepare(operation)) {
                    assertThat(f.configSchema()).containsEntry("installedVersion", 4)
                            .containsEntry("firstClearingStop", enablement).containsEntry("componentVersion", 3);
                    assertThat(preparing.advance(1).ready()).isFalse();
                    preparing.prepareCache(f.cache);
                }
                try (var resumed = f.resume(operation)) {
                    assertThat(resumed.advance(20).ready()).isTrue();
                }
            } else {
                try (var reopened = MongoConfigurationDomain.open(f.settings, "cluster")) {
                    var original = reopened.bindings().cachePreparation().orElseThrow();
                    var result = reopened.prepareInitialValidationSchema(original, f.cache, () -> {});
                    assertThat(result.ready()).isTrue();
                    assertThat(reopened.prepareInitialValidationSchema(original, f.cache, () -> {})).isEqualTo(result);
                }
            }
            assertThat(f.configSchema()).containsEntry("installedVersion", 4)
                    .containsEntry("firstClearingStop", enablement).containsEntry("componentVersion", 3);
            assertThat(SystemCollections.CONFIG_AI_PROVIDER_SETTINGS.on(f.configDb).find().first()).isEqualTo(aiRow);
            try (var reopened = MongoConfigurationDomain.open(f.settings, "cluster")) {
                assertThat(reopened.schemaVersion()).isEqualTo(4);
                assertThat(reopened.aiProviderSettings().get(OWNER)).contains(SETTING);
                assertThat(reopened.validationPreparations()).isNotNull();
            }
        }
    }

    @Test void originalAiInstallationAndControlledValidationPreparationComposeWithoutChangingTheEncryptedRow(){
        try(var f=new MongoValidationSchemaIT.Fixture(0,StorageBinding.Mode.CLOUD,true)){
            assertThat(f.configSchema().getInteger("installedVersion")).isEqualTo(2);
            assertThatThrownBy(f.configuration::validationPreparations).isInstanceOf(TapstateException.class);
            assertThatThrownBy(() -> f.configuration.pollingValidationTasks(() -> {})).isInstanceOf(TapstateException.class);
            f.configuration.aiProviderSettings().put(OWNER,SETTING);var row=SystemCollections.CONFIG_AI_PROVIDER_SETTINGS.on(f.configDb).find().first();
            var original=f.configuration.bindings().cachePreparation().orElseThrow();
            var receipt=f.configuration.prepareInitialValidationSchema(original,f.cache,()->{});assertThat(receipt.ready()).isTrue();
            assertThat(f.configSchema()).doesNotContainKey("aiOnly");
            assertThat(f.configuration.pollingValidationTasks(() -> {})).isNotNull();
            assertThat(f.configSchema().getInteger("installedVersion")).isEqualTo(3);assertThat(f.cacheSchema().getInteger("installedVersion")).isEqualTo(2);
            assertThat(SystemCollections.CONFIG_AI_PROVIDER_SETTINGS.on(f.configDb).find().first()).isEqualTo(row);
            try(var reopened=MongoConfigurationDomain.open(f.settings,"cluster")){
                assertThat(reopened.schemaVersion()).isEqualTo(3);assertThat(reopened.aiProviderSettings().get(OWNER)).contains(SETTING);
                assertThat(reopened.validationPreparations()).isNotNull();
                assertThat(reopened.prepareInitialValidationSchema(original,f.cache,()->{})).isEqualTo(receipt);
            }
            var before=f.configSchema();SystemCollections.CONFIG_AI_PROVIDER_SETTINGS.on(f.configDb).drop();
            try (var reopened = MongoConfigurationDomain.open(f.settings, "cluster")) {
                assertThat(reopened.aiProviderSettings().get(OWNER)).isEmpty();
            }
            assertThat(f.configuration.aiProviderSettings().get(OWNER)).isEmpty();
            assertThat(f.configSchema()).isEqualTo(before);assertThat(f.configDb.listCollectionNames()).doesNotContain("ai_provider_settings");
        }
    }

    @Test void originalValidationVersionTwoCannotFallBackToAiAfterMarkerLoss(){
        try(var f=new MongoValidationSchemaIT.Fixture(1)){
            f.upgrade();assertThat(f.configSchema().getInteger("installedVersion")).isEqualTo(2);
            assertThatThrownBy(()->f.configuration.aiProviderSettings().get(OWNER)).isInstanceOfSatisfying(TapstateException.class,error->assertThat(error.code()).isEqualTo(StoreError.AI_PROVIDER_SCHEMA_UNSUPPORTED));
            try (var active = MongoConfigurationDomain.open(f.settings, "cluster")) {
                SystemCollections.SCHEMA_MIGRATIONS.on(f.configDb).updateOne(new Document("_id", "config"),
                        new Document("$unset", new Document("validation", "")));
                assertThatThrownBy(() -> active.aiProviderSettings().put(OWNER, SETTING))
                        .isInstanceOfSatisfying(TapstateException.class, error ->
                                assertThat(error.code()).isEqualTo(StoreError.AI_PROVIDER_SCHEMA_UNSUPPORTED));
            }
            var version=SystemCollections.CONFIGURATION_VERSION.on(f.configDb).find().first();
            assertThatThrownBy(()->MongoConfigurationDomain.open(f.settings,"cluster")).isInstanceOf(TapstateException.class);
            assertThat(SystemCollections.CONFIGURATION_VERSION.on(f.configDb).find().first()).isEqualTo(version);
            assertThat(f.configDb.listCollectionNames()).doesNotContain("ai_provider_settings");
        }
    }

    @Test void residualValidationStructuresInAiVersionTwoPreventOpeningAndPreparation(){
        try(var f=new MongoValidationSchemaIT.Fixture(0,StorageBinding.Mode.CLOUD,true)){
            var before=f.configSchema();var version=SystemCollections.CONFIGURATION_VERSION.on(f.configDb).find().first();
            SystemCollections.SCHEMA_MIGRATIONS.on(f.configDb).updateOne(new Document("_id", "config"),
                    new Document("$unset", new Document("aiOnly", "")));
            before = f.configSchema();
            f.configDb.createCollection("validation_tasks");
            assertThatThrownBy(()->MongoConfigurationDomain.open(f.settings,"cluster")).isInstanceOf(TapstateException.class);
            assertThatThrownBy(() -> MongoConfigurationDomain.prepareConfigComponentIdentity(f.settings, "cluster"))
                    .isInstanceOfSatisfying(TapstateException.class, error ->
                        assertThat(error.code()).isEqualTo(StoreError.CONFIG_COMPONENT_IDENTITY_UNVERIFIED));
            assertThatThrownBy(()->f.configuration.prepareInitialValidationSchema(f.configuration.bindings().cachePreparation().orElseThrow(),f.cache,()->{})).isInstanceOf(TapstateException.class);
            assertThat(f.configSchema()).isEqualTo(before);assertThat(SystemCollections.CONFIGURATION_VERSION.on(f.configDb).find().first()).isEqualTo(version);
            assertThat(f.configDb.listCollectionNames()).doesNotContain("validation_reports","validation_differences");
        }
    }

    @Test void historicalValidationMarkerStillDeterminesFeatureIdentityAfterStructureLoss(){
        try(var f=new MongoValidationSchemaIT.Fixture(1)){
            f.upgrade();assertThat(f.configuration.artifacts().create(new SourceResource("healthy",null,"mongodb",Map.of("uri","mongodb://business.invalid/healthy"),null,null,null,null))).isEqualTo(ArtifactMutation.CREATED);
            SystemCollections.VALIDATION_REPORTS.on(f.configDb).drop();var before=SystemCollections.CONFIGURATION_VERSION.on(f.configDb).find().first();
            try (var reopened = MongoConfigurationDomain.open(f.settings, "cluster")) {
                assertThat(reopened.artifacts().get("healthy")).isPresent();
                assertThatThrownBy(() -> reopened.aiProviderSettings().put(OWNER, SETTING))
                        .isInstanceOfSatisfying(TapstateException.class, error ->
                                assertThat(error.code()).isEqualTo(StoreError.AI_PROVIDER_SCHEMA_UNSUPPORTED));
            }
            assertThat(SystemCollections.CONFIGURATION_VERSION.on(f.configDb).find().first()).isEqualTo(before);
            assertThat(f.configDb.listCollectionNames()).doesNotContain("validation_reports");
        }
    }

    @Test void composedMaintenanceBlocksOrdinaryWritesAndOnlyItsOriginalOperationFinishes(){
        try(var f=new MongoValidationSchemaIT.Fixture(1,StorageBinding.Mode.CLOUD,true)){
            f.configuration.aiProviderSettings().put(OWNER,SETTING);var row=SystemCollections.CONFIG_AI_PROVIDER_SETTINGS.on(f.configDb).find().first();var operation=UUID.randomUUID();
            try(var preparing=f.prepare(operation)){
                assertThat(f.configSchema().getInteger("installedVersion")).isEqualTo(3);
                assertThat(preparing.advance(1).ready()).isFalse();var version=SystemCollections.CONFIGURATION_VERSION.on(f.configDb).find().first();
                assertThatThrownBy(()->f.configuration.artifacts().create(source())).isInstanceOf(TapstateException.class);
                assertThatThrownBy(()->f.configuration.aiProviderSettings().put(OWNER,SETTING)).isInstanceOf(TapstateException.class);
                assertThatThrownBy(()->MongoConfigurationDomain.open(f.settings,"cluster")).isInstanceOf(TapstateException.class);
                assertThatThrownBy(()->f.resume(UUID.randomUUID())).isInstanceOf(TapstateException.class);
                assertThat(SystemCollections.CONFIGURATION_VERSION.on(f.configDb).find().first()).isEqualTo(version);
                preparing.prepareCache(f.cache);while(!preparing.advance(20).ready()){}
            }
            try(var reopened=MongoConfigurationDomain.open(f.settings,"cluster")){assertThat(reopened.aiProviderSettings().get(OWNER)).contains(SETTING);}
            assertThat(SystemCollections.CONFIG_AI_PROVIDER_SETTINGS.on(f.configDb).find().first()).isEqualTo(row);
            SystemCollections.VALIDATION_REPORTS.on(f.configDb).drop();var version=SystemCollections.CONFIGURATION_VERSION.on(f.configDb).find().first();
            try (var reopened = MongoConfigurationDomain.open(f.settings, "cluster")) {
                assertThat(reopened.aiProviderSettings().get(OWNER)).contains(SETTING);
            }
            assertThat(f.configuration.aiProviderSettings().get(OWNER)).contains(SETTING);
            assertThat(SystemCollections.CONFIGURATION_VERSION.on(f.configDb).find().first()).isEqualTo(version);
            assertThat(f.configDb.listCollectionNames()).doesNotContain("validation_reports");
        }
    }
    private static SourceResource source(){return new SourceResource("unexpected",null,"mongodb",Map.of("uri","mongodb://business.invalid/data"),null,null,null,null);}
}
