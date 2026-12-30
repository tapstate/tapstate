package io.tapstate.adapters.mongostore;

import com.mongodb.MongoBulkWriteException;
import com.mongodb.MongoCommandException;
import com.mongodb.MongoException;
import com.mongodb.MongoNamespace;
import com.mongodb.ServerAddress;
import com.mongodb.bulk.BulkWriteError;
import com.mongodb.bulk.BulkWriteResult;
import com.mongodb.bulk.BulkWriteUpsert;
import com.mongodb.client.*;
import com.mongodb.client.model.BulkWriteOptions;
import com.mongodb.client.model.InsertOneModel;
import com.mongodb.client.model.UpdateOptions;
import com.mongodb.client.result.UpdateResult;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.CdcEventCapability;
import io.tapstate.core.event.Op;
import io.tapstate.spi.store.*;
import org.bson.BsonDocument;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

@SuppressWarnings("unchecked")
class MongoSrsAdmissionTest {
    private static final String RING = "orders";
    private static final WorkloadClaimFence FENCE = new WorkloadClaimFence(
            new WorkloadClaimKey("cluster", WorkloadClaimType.CAPTURE, "capture"), new WorkloadOwner("node", "boot"), 1, 1, 1);
    private static final Map<Op, CdcEventCapability> EVIDENCE = Map.of(Op.UPDATE,
            new CdcEventCapability(CdcEventCapability.Emission.SUPPORTED, CdcEventCapability.BeforeImage.NONE));
    private final MongoClient client = mock(MongoClient.class, RETURNS_DEEP_STUBS);
    private final ClientSession session = mock(ClientSession.class);
    private final MongoCollection<Document> events = collection("events");
    private final MongoCollection<Document> bounds = collection("bounds");
    private final MongoCollection<Document> claims = collection("claims");
    private final MongoSrsModelStore models = mock(MongoSrsModelStore.class);
    private final MongoSrsCdcCapabilities capabilities = mock(MongoSrsCdcCapabilities.class);
    private final BulkWriteResult write = mock(BulkWriteResult.class);
    private final MongoSrsLogStore store;

    private static MongoCollection<Document> collection(String name) {
        MongoCollection<Document> result = mock(MongoCollection.class, RETURNS_SELF);
        when(result.getNamespace()).thenReturn(new MongoNamespace("cache", name));
        return result;
    }

    MongoSrsAdmissionTest() {
        when(client.startSession()).thenReturn(session);
        when(session.withTransaction(any(), any())).thenAnswer(call -> ((TransactionBody<?>) call.getArgument(0)).execute());
        when(models.cdcCapabilities()).thenReturn(capabilities);
        when(models.belongsTo(client, "cache")).thenReturn(true);
        var stored = mock(FindIterable.class);
        when(bounds.find(eq(session), any(Bson.class))).thenReturn(stored);
        when(stored.first()).thenReturn(MongoSrsLogBounds.tailKey(RING).append("trimmedThrough", 9L));
        when(bounds.updateOne(eq(session), any(Bson.class), any(Bson.class), any(UpdateOptions.class)))
                .thenReturn(UpdateResult.acknowledged(1, 0L, null));
        when(models.checkRing(eq(session), eq(RING), nullable(MongoSrsReadFacts.class))).thenReturn(new SrsLogBounds(20, 9));
        when(claims.updateOne(eq(session), any(Bson.class), any(Bson.class))).thenReturn(UpdateResult.acknowledged(1, 1L, null));
        when(events.bulkWrite(eq(session), anyList(), any(BulkWriteOptions.class))).thenReturn(write);
        when(models.requireEvent(eq(session), eq(RING), any(), eq(true))).thenReturn(new MongoSrsModelStore.EventModelRange(0, null));
        store = new MongoSrsLogStore(client, events, bounds, claims, models);
    }

    @Test
    void capabilityQueriesAreConfinedToTheRetainedPayloadInterval() {
        var proof = new SrsCdcCapabilityRange(10, 20, 2, FENCE, EVIDENCE);
        when(capabilities.ranges(RING, 10, 20)).thenReturn(List.of(proof));
        assertThat(store.cdcCapabilityRanges(RING, 0, 30)).containsExactly(proof);
        assertThat(store.cdcCapabilityRanges(RING, 0, 9)).isEmpty();
        assertThat(store.cdcCapabilityRanges(RING, 21, 30)).isEmpty();
        assertThatIllegalArgumentException().isThrownBy(() -> store.cdcCapabilityRanges(RING, -1, 9));
        assertThatIllegalArgumentException().isThrownBy(() -> store.cdcCapabilityRanges(RING, 14, 13));
        verify(capabilities).ranges(RING, 10, 20);
        verifyNoMoreInteractions(capabilities);
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 2})
    void theTailNeedsOneLiveDeclarationAtTheDurableHighWaterMark(int declarations) {
        var proof = new MongoSrsCdcCapabilities.Active(FENCE, EVIDENCE);
        when(capabilities.active(session, RING, 2, 20)).thenReturn(java.util.Collections.nCopies(declarations, proof));
        var live = mock(FindIterable.class);
        when(claims.find(eq(session), any(Bson.class))).thenReturn(live);
        when(live.first()).thenReturn(new Document());
        assertThat(store.activeCdcCapabilities(RING, 2)).isEqualTo(declarations == 1 ? EVIDENCE : Map.of());
        verify(models, times(declarations == 1 ? 1 : 0)).requireCapabilityWriter(session, RING, FENCE, 2);
    }

    @Test
    void anUnavailableTailIsUnknownEvenWithAPreviousDeclaration() {
        when(capabilities.active(session, RING, 2, 20)).thenThrow(new MongoException("unavailable"));
        assertThat(store.activeCdcCapabilities(RING, 2)).isEmpty();
        assertThat(store.activeCdcCapabilities(RING, 0)).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void aReopenedReaderUsesItsCurrentFenceAndBoundaryEvenWhenItsProbeIsUnknown(boolean known) {
        var declaration = known ? EVIDENCE : Map.<Op,CdcEventCapability>of();
        store.declareCdcCapabilities(RING, 2, FENCE, declaration);
        verify(models).requireCapabilityWriter(session, RING, FENCE, 2);
        verify(capabilities).declare(session, RING, 2, FENCE, 20, declaration);
        assertThatIllegalArgumentException().isThrownBy(() -> store.declareCdcCapabilities(RING, 0, FENCE, declaration));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void aFailedDeclarationMustDisableTheExistingGrantBeforeAWriterCanContinue(boolean disabled) {
        doThrow(new MongoException("evidence unavailable")).when(capabilities).declare(session, RING, 2, FENCE, 20, EVIDENCE);
        when(capabilities.disable(FENCE, 2)).thenReturn(disabled);
        if (disabled) store.declareCdcCapabilities(RING, 2, FENCE, EVIDENCE);
        else assertThatThrownBy(() -> store.declareCdcCapabilities(RING, 2, FENCE, EVIDENCE))
                .isInstanceOfSatisfying(TapstateException.class, e -> assertThat(e.code()).isEqualTo(IoError.STORE_UNAVAILABLE));
        verify(capabilities).disable(FENCE, 2);
        verify(models).requireCapabilityWriter(session, RING, FENCE, 2);
    }

    @Test
    void aRejectedDeclarationFreezesTheReaderBeforeAnyLaterAppend() {
        doThrow(new MongoException("declaration rejected")).when(capabilities).declare(session, RING, 2, FENCE, 20, EVIDENCE);
        when(capabilities.disable(FENCE, 2)).thenReturn(true);
        store.declareCdcCapabilities(RING, 2, FENCE, EVIDENCE);
        store.store(RING, 21, row(2));
        verify(capabilities, never()).append(any(), any(), anyLong(), any(), anyLong(), anyLong(), anyBoolean());
        verify(bounds).updateOne(eq(session), eq(MongoSrsLogBounds.headKey(RING)), any(Bson.class), any(UpdateOptions.class));
    }

    private static SrsLogRecord row(long epoch) {
        return new SrsLogRecord("offset", Op.INSERT, 500L, null, Map.of("id", "order"), 1, FENCE, epoch);
    }

    @ParameterizedTest
    @CsvSource({"1,0,0,new", "0,1,0,unchanged", "0,1,1,replacement"})
    void appendClassifiesTheActualWriteResultBeforeChangingEvidence(int inserted, int matched, int modified, String kind) {
        if (inserted == 0) failInserts(11000);
        when(write.getUpserts()).thenReturn(java.util.Collections.nCopies(inserted, mock(BulkWriteUpsert.class)));
        when(write.getMatchedCount()).thenReturn(matched);
        when(write.getModifiedCount()).thenReturn(modified);
        store.store(RING, 21, row(2));
        if (kind.equals("unchanged")) verifyNoInteractions(capabilities);
        else verify(capabilities).append(session, RING, 2, FENCE, 21, 21, kind.equals("new"));
        // A stored event aborts the inserting transaction, and a new one redoes the append with upserts.
        verify(events).bulkWrite(eq(session), argThat(writes -> writes.getFirst() instanceof InsertOneModel), any(BulkWriteOptions.class));
        verify(events, times(kind.equals("new") ? 0 : 1)).bulkWrite(eq(session),
                argThat(writes -> !(writes.getFirst() instanceof InsertOneModel)), any(BulkWriteOptions.class));
        verify(session, times(kind.equals("new") ? 1 : 2)).withTransaction(any(), any());
        // The redo checks the capture claim and the event's model again.
        verify(claims, times(kind.equals("new") ? 1 : 2)).updateOne(eq(session), any(Bson.class), any(Bson.class));
        verify(models, times(kind.equals("new") ? 1 : 2)).requireEvent(eq(session), eq(RING), any(), eq(true));
        verify(bounds).updateOne(eq(session), eq(MongoSrsLogBounds.headKey(RING)), any(Bson.class), any(UpdateOptions.class));
    }

    @Test
    void anInsertFailureOtherThanADuplicateFailsTheAppendWithoutUpserts() {
        failInserts(121);
        assertThatThrownBy(() -> store.store(RING, 21, row(2))).isInstanceOf(TapstateException.class);
        verify(events, never()).bulkWrite(eq(session), argThat(writes -> !(writes.getFirst() instanceof InsertOneModel)),
                any(BulkWriteOptions.class));
        verify(session).withTransaction(any(), any());
    }

    private void failInserts(int code) {
        doThrow(new MongoBulkWriteException(BulkWriteResult.acknowledged(0, 0, 0, 0, List.of(), List.of()),
                List.of(new BulkWriteError(code, "write failed", new BsonDocument(), 0)), null, new ServerAddress(), Set.of()))
                .when(events).bulkWrite(eq(session), argThat(writes -> writes.getFirst() instanceof InsertOneModel), any(BulkWriteOptions.class));
    }

    @Test
    void mixedEpochsCannotPublishEvenOneEvent() {
        assertThatIllegalArgumentException().isThrownBy(() -> store.storeAll(RING, 21, List.of(row(2), row(3))));
        verify(events, never()).bulkWrite(any(ClientSession.class), anyList(), any(BulkWriteOptions.class));
    }

    @ParameterizedTest
    @ValueSource(strings = {"write-rejected", "uncertain-commit", "transient", "network", "unrecognized"})
    void writeFailuresWithoutConfirmedAbortCannotFallBackToAnUnfencedAppend(String kind) {
        var error = new MongoCommandException(BsonDocument.parse("{ok: 0, code: " +
                (kind.equals("unrecognized") ? 91 : 121) + ", errmsg: 'write failed'}"), new ServerAddress());
        if (kind.equals("uncertain-commit")) error.addLabel(MongoException.UNKNOWN_TRANSACTION_COMMIT_RESULT_LABEL);
        if (kind.equals("transient")) error.addLabel(MongoException.TRANSIENT_TRANSACTION_ERROR_LABEL);
        doThrow(kind.equals("network") ? new MongoException("transport closed") : error)
                .when(capabilities).append(session, RING, 2, FENCE, 21, 21, true);
        assertThatThrownBy(() -> store.store(RING, 21, row(2))).isInstanceOf(TapstateException.class);
        verify(capabilities, never()).disable(any(), anyLong());
        verify(events).bulkWrite(eq(session), anyList(), any(BulkWriteOptions.class));
    }
}
