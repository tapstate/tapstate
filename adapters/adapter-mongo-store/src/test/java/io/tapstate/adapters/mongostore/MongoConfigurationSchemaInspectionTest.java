package io.tapstate.adapters.mongostore;

import com.mongodb.MongoClientSettings;
import com.mongodb.MongoOperationTimeoutException;
import com.mongodb.ReadConcern;
import com.mongodb.TransactionOptions;
import com.mongodb.client.ClientSession;
import com.mongodb.client.FindIterable;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.TransactionBody;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.IoError;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class MongoConfigurationSchemaInspectionTest {
    private static final String CLUSTER = "installed-cluster";

    @Test
    void reportsTheInstalledVersionWithoutAdvancingTheMarker() {
        var schema = MongoFirstClearingStopSchema.enablement(CLUSTER, 3);
        assertThat(inspect(identity(), schema)).isEqualTo(new MongoConfigurationDomain.SchemaVersions(4, 7));
    }

    @ParameterizedTest
    @ValueSource(longs = {0, -1})
    void rejectsNonPositiveReadBudgetsBeforeServerSelection(long seconds) {
        var settings = new MongoConnectionSettings("mongodb://fixture.invalid/config", null, Duration.ofSeconds(seconds));
        var connection = mock(MongoConnection.class);
        try (var connections = mockStatic(MongoConnection.class)) {
            connections.when(() -> MongoConnection.forConfiguration(settings)).thenReturn(connection);
            assertThatThrownBy(() -> MongoConfigurationDomain.inspectSchema(settings, CLUSTER))
                    .isInstanceOfSatisfying(TapstateException.class, error -> {
                        assertThat(error.code()).isEqualTo(IoError.STORE_UNAVAILABLE);
                        assertThat(error.args()).containsEntry("detail", "MongoOperationTimeoutException");
                    });
            verify(connection).close();
            verifyNoMoreInteractions(connection);
        }
    }

    @Test
    void boundsTheAdminHelloAndClosesTheClientOnTimeout() {
        var settings = new MongoConnectionSettings("mongodb://fixture.invalid/config", null, Duration.ofSeconds(3));
        var client = mock(MongoClient.class);
        var admin = mock(MongoDatabase.class);
        var bounded = mock(MongoDatabase.class);
        when(client.getDatabase("admin")).thenReturn(admin);
        when(admin.withTimeout(anyLong(), eq(TimeUnit.MILLISECONDS))).thenReturn(bounded);
        when(bounded.runCommand(new Document("hello", 1))).thenThrow(new MongoOperationTimeoutException("stalled"));
        try (var clients = mockStatic(MongoClients.class)) {
            clients.when(() -> MongoClients.create(any(MongoClientSettings.class))).thenReturn(client);
            assertThatThrownBy(() -> MongoConfigurationDomain.inspectSchema(settings, CLUSTER))
                    .isInstanceOfSatisfying(TapstateException.class,
                            error -> assertThat(error.code()).isEqualTo(StoreError.UNREACHABLE));
            verify(admin).withTimeout(longThat(ms -> ms > 0 && ms <= settings.serverSelectionTimeout().toMillis()),
                    eq(TimeUnit.MILLISECONDS));
            verify(client, never()).startSession();
            verify(client).close();
        }
    }

    static Stream<Arguments> invalidIdentities() {
        return Stream.of(Arguments.of(null, null), Arguments.of("clusterId", "foreign"),
                Arguments.of("layoutId", "other"), Arguments.of("bindingVersion", 1),
                Arguments.of("bindingVersion", -1L));
    }

    @ParameterizedTest
    @MethodSource("invalidIdentities")
    void refusesUnverifiedInstallations(String field, Object value) {
        Document identity = field == null ? null : identity().append(field, value);
        assertUnreadable(identity, new Document("installedVersion", 3), "cluster", "identity");
    }

    static Stream<Document> invalidMarkers() {
        return Stream.of(null, new Document("installedVersion", 4L), new Document("installedVersion", 0));
    }

    @ParameterizedTest
    @MethodSource("invalidMarkers")
    void refusesMissingOrMalformedVersions(Document schema) {
        assertUnreadable(identity(), schema, "config", "installedVersion");
    }

    @Test
    void refusesAnActivationFromAnotherCluster() {
        assertUnreadable(identity(), MongoFirstClearingStopSchema.enablement("foreign", 3), "config", "firstClearingStop");
    }

    @Test
    void refusesAMissingBaseVersionForTheSupportedSchema() {
        assertUnreadable(identity(), new Document("installedVersion", 6), "config", "startAdmissionBaseVersion");
    }

    @Test
    void refusesAnUnboundConversationVersion() {
        assertUnreadable(identity(), new Document("installedVersion", 7), "config", "builderConversations");
    }

    @Test
    void reportsBothVersionsWhenTheStoreIsNewerThanTheBinary() {
        assertThat(inspect(identity(), new Document("installedVersion", 8)))
                .isEqualTo(new MongoConfigurationDomain.SchemaVersions(8, 7));
    }

    private static Document identity() {
        return new Document("clusterId", CLUSTER).append("layoutId", MongoConfigurationDomain.LAYOUT)
                .append("bindingVersion", 0L);
    }

    private static void assertUnreadable(Document identity, Document schema, String id, String field) {
        assertThatThrownBy(() -> inspect(identity, schema))
                .isInstanceOfSatisfying(TapstateException.class, error -> {
                    assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                    assertThat(error.args()).isEqualTo(Map.of("id", id, "field", field));
                });
    }

    private static MongoConfigurationDomain.SchemaVersions inspect(Document identity, Document schema) {
        var settings = new MongoConnectionSettings("mongodb://fixture.invalid/config", null, Duration.ofSeconds(5));
        var connection = mock(MongoConnection.class);
        var client = mock(MongoClient.class);
        var database = mock(MongoDatabase.class);
        var session = mock(ClientSession.class);
        when(connection.client()).thenReturn(client);
        when(connection.database()).thenReturn(database);
        when(client.startSession()).thenReturn(session);
        when(session.withTransaction(any(), any(TransactionOptions.class))).thenAnswer(call -> {
            assertThat(call.<TransactionOptions>getArgument(1).getReadConcern()).isEqualTo(ReadConcern.SNAPSHOT);
            return call.<TransactionBody<?>>getArgument(0).execute();
        });
        var identities = row(database, session, "cluster_identity", "cluster", identity);
        var markers = row(database, session, "schema_migrations", "config", schema);
        try (var connections = mockStatic(MongoConnection.class)) {
            connections.when(() -> MongoConnection.forConfiguration(settings)).thenReturn(connection);
            var versions = MongoConfigurationDomain.inspectSchema(settings, CLUSTER);
            verify(connection).verifyConnectivity(any(MongoReadBudget.class));
            verify(connection).close();
            verify(session).withTransaction(any(), any(TransactionOptions.class));
            verifyNoMoreInteractions(ignoreStubs(database, identities, markers));
            return versions;
        }
    }

    @SuppressWarnings("unchecked")
    private static MongoCollection<Document> row(MongoDatabase database, ClientSession session, String name,
                                                  String id, Document value) {
        MongoCollection<Document> collection = mock(MongoCollection.class);
        FindIterable<Document> query = mock(FindIterable.class);
        when(database.getCollection(name)).thenReturn(collection);
        when(collection.find(session, new Document("_id", id))).thenReturn(query);
        when(query.first()).thenReturn(value);
        return collection;
    }
}
