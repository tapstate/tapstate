package io.tapstate.adapters.mongostore;

import com.mongodb.MongoNamespace;
import com.mongodb.client.AggregateIterable;
import com.mongodb.client.ClientSession;
import com.mongodb.client.FindIterable;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.TransactionBody;
import com.mongodb.client.model.UpdateOptions;
import com.mongodb.client.result.UpdateResult;
import io.tapstate.core.event.Op;
import io.tapstate.spi.store.CacheBusinessScope;
import io.tapstate.spi.store.SrsLogBounds;
import io.tapstate.spi.store.SrsLogRecord;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.spi.store.WorkloadClaimKey;
import io.tapstate.spi.store.WorkloadClaimType;
import io.tapstate.spi.store.WorkloadOwner;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** One load or batch read shares its read facts across every check of an attempt, and a retried attempt gets new ones. */
@SuppressWarnings("unchecked")
class MongoSrsLogStoreReadFactsTest {
    private static final String RING = "srs.chain.orders";
    private static final CacheBusinessScope SCOPE = new CacheBusinessScope("cluster", 1, "incarnation");
    private static final WorkloadClaimFence FENCE = new WorkloadClaimFence(
            new WorkloadClaimKey("cluster", WorkloadClaimType.CAPTURE, "capture"), new WorkloadOwner("node", "boot"), 1, 1, 1);
    private final MongoClient client = mock(MongoClient.class, RETURNS_DEEP_STUBS);
    private final ClientSession session = mock(ClientSession.class);
    private final MongoDatabase database = mock(MongoDatabase.class, RETURNS_DEEP_STUBS);
    private final MongoSrsModelStore models = mock(MongoSrsModelStore.class);
    private final MongoSrsLogStore store;

    MongoSrsLogStoreReadFactsTest() {
        when(client.startSession()).thenReturn(session);
        when(session.hasActiveTransaction()).thenReturn(true);
        // The driver runs the callback again after a transient failure; the first result is discarded.
        when(session.withTransaction(any(), any())).thenAnswer(call -> {
            var body = (TransactionBody<?>) call.getArgument(0);
            body.execute();
            return body.execute();
        });
        when(models.belongsTo(client, "cache")).thenReturn(true);
        when(models.readFacts(session)).thenAnswer(call ->
                new MongoSrsReadFacts(session, database, SCOPE, false));
        when(models.checkRing(eq(session), eq(RING), any())).thenReturn(new SrsLogBounds(0, -1));
        when(models.requireEvent(eq(session), eq(RING), any(), eq(false), any()))
                .thenReturn(new MongoSrsModelStore.EventModelRange(0, null));
        when(models.requireEvent(eq(session), eq(RING), any(), eq(true))).thenReturn(new MongoSrsModelStore.EventModelRange(0, null));
        var stored = new Document("_id", MongoSrsLogStore.key(RING, 0)).append("op", Op.INSERT.symbol()).append("ts", 1L)
                .append("schemaVer", 0L).append("epoch", 7L).append("captureFence", WorkloadClaimDocuments.stored(FENCE));
        MongoCollection<Document> events = collection("srs_events");
        FindIterable<Document> found = mock(FindIterable.class, RETURNS_SELF);
        when(events.find(eq(session), any(Bson.class))).thenReturn(found);
        when(found.first()).thenReturn(stored);
        when(found.into(any())).thenAnswer(call -> {
            Collection<Document> rows = call.getArgument(0);
            rows.add(stored);
            return rows;
        });
        // An append reads the ring's tail and advances its existing head.
        MongoCollection<Document> bounds = collection("srs_log_bounds");
        FindIterable<Document> tail = mock(FindIterable.class, RETURNS_SELF);
        when(bounds.find(eq(session), any(Bson.class))).thenReturn(tail);
        when(tail.first()).thenReturn(MongoSrsLogBounds.emptyTail(RING));
        when(bounds.updateOne(eq(session), any(Bson.class), any(Bson.class), any(UpdateOptions.class)))
                .thenReturn(UpdateResult.acknowledged(1, 1L, null));
        store = new MongoSrsLogStore(client, events, bounds, collection("workload_claims"), models);
    }

    private static MongoCollection<Document> collection(String name) {
        MongoCollection<Document> result = mock(MongoCollection.class, RETURNS_SELF);
        when(result.getNamespace()).thenReturn(new MongoNamespace("cache", name));
        return result;
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void eachAttemptSharesItsOwnFactsAcrossTheBusinessRingAndModelChecks(boolean batch) {
        if (batch) assertThat(store.readBatch(RING, 0, 1).records()).containsOnlyKeys(0L);
        else assertThat(store.load(RING, 0)).isPresent();

        var opened = ArgumentCaptor.forClass(MongoSrsReadFacts.class);
        var ring = ArgumentCaptor.forClass(MongoSrsReadFacts.class);
        var model = ArgumentCaptor.forClass(MongoSrsReadFacts.class);
        var closed = ArgumentCaptor.forClass(MongoSrsReadFacts.class);
        verify(models, times(2)).beforeAttempt(eq(session), opened.capture());
        verify(models, times(2)).checkRing(eq(session), eq(RING), ring.capture());
        verify(models, times(2)).requireEvent(eq(session), eq(RING), any(), eq(false), model.capture());
        verify(models, times(2)).checkDomain(eq(session), closed.capture());
        List<MongoSrsReadFacts> attempts = opened.getAllValues();
        assertThat(attempts).doesNotContainNull();
        assertThat(attempts.get(0)).isNotSameAs(attempts.get(1));
        assertThat(ring.getAllValues()).isEqualTo(attempts);
        assertThat(model.getAllValues()).isEqualTo(attempts);
        assertThat(closed.getAllValues()).isEqualTo(attempts);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void anAppendOpensAndClosesItsIdentityChecksWithoutReadFacts(boolean batch) {
        var record = new SrsLogRecord("offset", Op.INSERT, 1L, null, Map.of("id", 1), 0L, null, 7L);
        if (batch) store.storeAll(RING, 0, List.of(record, record));
        else store.store(RING, 0, record);

        verify(models, times(2)).beforeAttempt(session, null);
        verify(models, times(2)).checkDomain(session, null);
        verify(models, never()).readFacts(any());
    }

    @Test
    void theClosingIdentityCheckStillRequiresThisProcessToBeActiveWithoutReadingTheIdentityAgain() {
        var activeChecks = new AtomicInteger();
        var real = new MongoSrsModelStore(client, database, SCOPE, () -> {
            if (activeChecks.incrementAndGet() == 2) throw new IllegalStateException("this process is no longer active");
        }, () -> {});
        MongoCollection<Document> identities = mock(MongoCollection.class);
        AggregateIterable<Document> identity = mock(AggregateIterable.class);
        when(database.getCollection("cache_identity")).thenReturn(identities);
        when(identities.aggregate(eq(session), anyList())).thenReturn(identity);
        when(identity.first()).thenReturn(readyIdentity());
        var facts = new MongoSrsReadFacts(session, database, SCOPE, false);

        real.checkDomain(session, facts);
        assertThatThrownBy(() -> real.checkDomain(session, facts)).isInstanceOf(IllegalStateException.class)
                .hasMessage("this process is no longer active");
        real.checkDomain(session, facts);

        assertThat(activeChecks).hasValue(3);
        verify(identities, times(1)).aggregate(eq(session), anyList());
    }

    /** The cache identity row and its business schema, as the identity aggregate returns them for a ready cache. */
    private static Document readyIdentity() {
        var identity = new Document("_id", "cluster").append("clusterId", SCOPE.clusterId())
                .append("layoutId", MongoConfigurationDomain.LAYOUT).append("bindingVersion", 1L)
                .append("cacheIncarnation", SCOPE.cacheIncarnation()).append("businessPhase", "READY")
                .append("businessPreparationId", "business-a");
        var schema = new Document("_id", "business").append("installedVersion", 1).append("phase", "READY")
                .append("epoch", 1L).append("operationId", "business-a");
        return new Document("identity", identity).append("schema", List.of(schema));
    }
}
