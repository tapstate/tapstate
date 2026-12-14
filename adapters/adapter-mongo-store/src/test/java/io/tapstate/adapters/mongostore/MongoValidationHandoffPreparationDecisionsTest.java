package io.tapstate.adapters.mongostore;

import com.mongodb.client.TransactionBody;
import com.mongodb.TransactionOptions;
import com.mongodb.client.ClientSession;
import com.mongodb.client.FindIterable;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.result.UpdateResult;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.CacheAuthScope;
import io.tapstate.spi.store.CacheBusinessScope;
import io.tapstate.spi.store.CachePreparation;
import io.tapstate.spi.store.StorageBinding;
import io.tapstate.spi.store.StorageSetupScope;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class MongoValidationHandoffPreparationDecisionsTest {
    private static final UUID OPERATION = UUID.fromString("c03b9834-3127-47ea-90c6-0eb31d7f57f9");
    private static final CacheBusinessScope CACHE = new CacheBusinessScope("cluster", 1, "cache-original");

    @Test
    void aDrainedOriginalBeginsOnceAndReplayKeepsTheOriginalOperation() {
        var f = new Fixture();
        f.preparation.begin(f.bindings, f.original, OPERATION, null);
        assertThat(f.published).isEqualTo(new Document("$set", new Document("validation.successHandoff",
                marker(OPERATION, "PREPARING"))));
        f.validation.put("successHandoff", marker(OPERATION, "PREPARING"));
        f.published = null;
        f.preparation.begin(f.bindings, f.original, OPERATION, null);
        assertThat(f.published).isNull();
        assertThatThrownBy(() -> f.preparation.begin(f.bindings, f.original, UUID.randomUUID(), null))
                .isInstanceOf(TapstateException.class);
    }

    @ParameterizedTest
    @ValueSource(strings = {"missing-identity", "foreign-cluster", "foreign-layout", "foreign-validation-scope",
            "incomplete-validation", "legacy-validation", "incomplete-scheduling", "different-cache", "missing-binding",
            "permission-held", "failed-publication"})
    void preparationCannotPublishWithoutItsOriginalReadyAndDrainedScope(String damage) {
        var f = new Fixture();
        switch (damage) {
            case "missing-identity" -> f.identity = null;
            case "foreign-cluster" -> f.identity.put("clusterId", "foreign");
            case "foreign-layout" -> f.identity.put("layoutId", "foreign");
            case "foreign-validation-scope" -> f.validation.put("scope",
                    MongoValidationControlStore.scope(new CacheBusinessScope("foreign", 1, "cache-original")));
            case "incomplete-validation" -> f.validation.put("phase", "PREPARING");
            case "legacy-validation" -> f.schema.put("validation", MongoValidationSchema.marker("operation", "READY", 0, CACHE));
            case "incomplete-scheduling" -> f.validation.get("scheduledAdmission", Document.class).put("phase", "PREPARING");
            case "different-cache" -> when(f.bindings.cachePreparationForTransaction(f.session)).thenReturn(Optional.of(
                    new CachePreparation("replacement", new CacheAuthScope("cluster", 2, StorageBinding.Mode.OP, "other", 1))));
            case "missing-binding" -> when(f.bindings.cachePreparationForTransaction(f.session)).thenReturn(Optional.empty());
            case "permission-held" -> f.pendingTask = new Document("_id", "held");
            case "failed-publication" -> f.matched = 0;
            default -> throw new AssertionError(damage);
        }
        assertThatThrownBy(() -> f.preparation.begin(f.bindings, f.original, OPERATION, null))
                .isInstanceOf(TapstateException.class);
        assertThat(f.matched == 0 || f.published == null).isTrue();
    }

    @ParameterizedTest
    @ValueSource(strings = {"missing-setup", "wrong-phase", "missing-installation-binding", "different-installation-binding"})
    void enrollmentMustBelongToTheCompleteOriginalInstallation(String damage) {
        var f = new Fixture();
        switch (damage) {
            case "missing-setup" -> f.setup = null;
            case "wrong-phase" -> f.setup.put("phase", "STORAGE_BOUND");
            case "missing-installation-binding" -> when(f.bindings.loadForTransaction(f.session)).thenReturn(Optional.empty());
            case "different-installation-binding" -> when(f.bindings.loadForTransaction(f.session)).thenReturn(Optional.of(
                    new StorageBinding(new StorageSetupScope("cluster", "installation", "replacement", 2),
                            StorageBinding.Mode.OP, 1, "views", f.binding.cache())));
            default -> throw new AssertionError(damage);
        }
        assertThatThrownBy(() -> f.preparation.begin(f.bindings, f.original, OPERATION, f.binding))
                .isInstanceOf(TapstateException.class);
        assertThat(f.published).isNull();
    }

    @Test
    void aCompleteMatchingInstallationCanEnrollTheAbsentRulesBeforePreparation() {
        var f = new Fixture();
        f.preparation.begin(f.bindings, f.original, OPERATION, f.binding);
        assertThat(f.published).isEqualTo(new Document("$set", new Document("validation.successHandoff",
                marker(OPERATION, "PREPARING"))));
    }

    private static Document marker(UUID operation, String phase) {
        return new Document("formatVersion", 1).append("operationId", operation.toString()).append("phase", phase);
    }

    @SuppressWarnings("unchecked")
    private static final class Fixture {
        final MongoConnection connection = mock(MongoConnection.class);
        final MongoClient client = mock(MongoClient.class);
        final MongoDatabase database = mock(MongoDatabase.class);
        final ClientSession session = mock(ClientSession.class);
        final MongoStorageBindingStore bindings = mock(MongoStorageBindingStore.class);
        final CachePreparation original = new CachePreparation("original",
                new CacheAuthScope("cluster", 1, StorageBinding.Mode.OP, "cache-original", 1));
        final StorageBinding binding = new StorageBinding(new StorageSetupScope("cluster", "installation", "setup", 1),
                StorageBinding.Mode.OP, 1, "views",
                new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB, "mongodb://fixture/cache", "cache", null));
        final Map<String, MongoCollection<Document>> collections = new HashMap<>();
        final Document validation = MongoValidationSchema.configurationMarker("original", "READY", 0, CACHE);
        final Document schema = new Document("installedVersion", 3).append("validation", validation);
        Document identity = new Document("_id", "cluster").append("clusterId", "cluster").append("layoutId", MongoConfigurationDomain.LAYOUT);
        Document setup = new Document("phase", "COMPLETE");
        Document pendingTask;
        Document published;
        int matched = 1;
        final MongoValidationSuccessHandoffPreparation preparation;

        Fixture() {
            when(connection.client()).thenReturn(client);
            when(connection.database()).thenReturn(database);
            when(client.startSession()).thenReturn(session);
            when(session.hasActiveTransaction()).thenReturn(true);
            when(session.withTransaction(any(TransactionBody.class), any(TransactionOptions.class)))
                    .thenAnswer(call -> ((TransactionBody<Object>) call.getArgument(0)).execute());
            when(bindings.cachePreparationForTransaction(session)).thenReturn(Optional.of(original));
            when(bindings.loadForTransaction(session)).thenReturn(Optional.of(binding));
            when(database.getCollection(anyString())).thenAnswer(call ->
                    collections.computeIfAbsent(call.getArgument(0), this::collection));
            preparation = new MongoValidationSuccessHandoffPreparation(connection, "cluster", new MongoReadBudget(Duration.ofSeconds(10)));
        }

        private MongoCollection<Document> collection(String name) {
            MongoCollection<Document> collection = mock(MongoCollection.class);
            when(collection.find(eq(session), any(Bson.class))).thenAnswer(call -> {
                Document found = null;
                if (name.equals(SystemCollections.CONFIG_CLUSTER_IDENTITY.collectionName())) found = identity;
                if (name.equals(SystemCollections.SCHEMA_MIGRATIONS.collectionName())) found = schema;
                if (name.equals(SystemCollections.VALIDATION_TASKS.collectionName())) found = pendingTask;
                if (name.equals(SystemCollections.STORAGE_SETUP.collectionName())) found = setup;
                FindIterable<Document> query = mock(FindIterable.class, RETURNS_SELF);
                when(query.first()).thenReturn(found);
                return query;
            });
            when(collection.updateOne(eq(session), any(Bson.class), any(Bson.class))).thenAnswer(call -> {
                published = call.getArgument(2);
                return UpdateResult.acknowledged(matched, (long) matched, null);
            });
            return collection;
        }
    }
}
