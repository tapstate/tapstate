package io.tapstate.adapters.mongostore;

import com.mongodb.MongoException;
import com.mongodb.client.ClientSession;
import com.mongodb.client.ListCollectionsIterable;
import com.mongodb.client.ListIndexesIterable;
import com.mongodb.client.FindIterable;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoCursor;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.Collation;
import com.mongodb.client.model.UpdateOptions;
import io.tapstate.core.event.CdcEventCapability;
import io.tapstate.core.event.Op;
import io.tapstate.spi.store.CacheBusinessScope;
import io.tapstate.spi.store.SrsCdcCapabilityRange;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.spi.store.WorkloadClaimKey;
import io.tapstate.spi.store.WorkloadClaimType;
import io.tapstate.spi.store.WorkloadOwner;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@SuppressWarnings("unchecked")
class MongoSrsCdcCapabilitiesTest {
    private static final String RING = "srs.orders";
    private static final WorkloadClaimFence FENCE = new WorkloadClaimFence(
            new WorkloadClaimKey("cluster", WorkloadClaimType.CAPTURE, "cap"),
            new WorkloadOwner("node", "boot"), 1, 1, 1);
    private static final CdcEventCapability FULL = new CdcEventCapability(
            CdcEventCapability.Emission.SUPPORTED, CdcEventCapability.BeforeImage.FULL);
    private final MongoCollection<Document> collection = mock(MongoCollection.class, RETURNS_SELF);
    private final FindIterable<Document> query = mock(FindIterable.class, RETURNS_SELF);
    private final MongoCursor<Document> cursor = mock(MongoCursor.class);
    private final MongoDatabase db = mock(MongoDatabase.class);
    private final MongoSrsCdcCapabilities store;

    MongoSrsCdcCapabilitiesTest() {
        when(db.getCollection(SystemCollections.SRS_CDC_CAPABILITIES.collectionName())).thenReturn(collection);
        when(collection.find(any(Bson.class))).thenReturn(query);
        when(query.iterator()).thenReturn(cursor);
        store = new MongoSrsCdcCapabilities(db, new CacheBusinessScope("cluster", 1, "cache"));
    }

    private static Document range(long first, long last) {
        return new Document("first", first).append("last", last);
    }

    private static Document row() {
        var id = new Document("cacheIncarnation", "cache").append("ring", RING).append("epoch", 2L)
                .append("fence", WorkloadClaimDocuments.stored(FENCE));
        var capability = new Document("emission", "SUPPORTED").append("before", "FULL");
        return new Document("_id", id).append("formatVersion", 1).append("through", 20L)
                .append("ranges", List.of(range(8, 20), range(0, 3)))
                .append("capabilities", new Document(Op.UPDATE.symbol(), capability));
    }

    private void returnRows(List<Document> rows) {
        var iter = rows.iterator();
        when(cursor.hasNext()).thenAnswer(call -> iter.hasNext());
        when(cursor.next()).thenAnswer(call -> iter.next());
    }

    @Test
    void rangeReadsClipAndSortOnlyProvenSpansAndIgnoreAnUnknownOperationIndependently() {
        var stored = row();
        stored.get("capabilities", Document.class).put(Op.DELETE.symbol(),
                new Document("emission", "FUTURE").append("before", "PARTIAL"));
        stored.put("ranges", List.of(range(8, 20), range(0, 3), range(-1, 1), range(12, 11),
                range(19, 21), range(18, 19), range(0, 0), new Document("first", 3), "unknown"));
        returnRows(List.of(stored));
        assertThat(store.ranges(RING, 2, 15)).containsExactly(
                new SrsCdcCapabilityRange(2, 3, 2, FENCE, Map.of(Op.UPDATE, FULL)),
                new SrsCdcCapabilityRange(8, 15, 2, FENCE, Map.of(Op.UPDATE, FULL)));
        verify(query).collation(Collation.builder().locale("simple").build());
        verify(query).hintString("srs_capability_range");
        verify(cursor).close();
    }

    @Test
    void mismatchedIdentitiesAndUnreadableDeclarationsCannotProveCoverage() {
        var mutations = Stream.<Consumer<Document>>of(
                r -> r.put("formatVersion", 2), r -> r.put("through", "20"), r -> r.put("_id", "old"),
                r -> r.get("_id", Document.class).put("other", true),
                r -> r.get("_id", Document.class).put("cacheIncarnation", "prior"),
                r -> r.get("_id", Document.class).put("ring", "SRS.ORDERS"),
                r -> r.get("_id", Document.class).put("epoch", "2"),
                r -> r.get("_id", Document.class).put("epoch", 0L),
                r -> r.get("_id", Document.class).put("fence", false),
                r -> r.get("_id", Document.class).put("fence", new Document()),
                r -> r.put("ranges", "old"), r -> r.put("capabilities", false),
                r -> r.put("capabilities", new Document()),
                r -> r.put("capabilities", new Document(Op.UPDATE.symbol(), new Document("before", "FULL"))),
                r -> r.put("capabilities", new Document(Op.UPDATE.symbol(),
                        new Document("before", 1).append("emission", "SUPPORTED"))));
        returnRows(mutations.map(mutation -> { var r = row(); mutation.accept(r); return r; }).toList());
        assertThat(store.ranges(RING, 4, 9)).isEmpty();
    }

    @Test
    void anUnavailableCursorKeepsOnlyTheIntervalsAlreadyDecoded() {
        when(cursor.hasNext()).thenReturn(true).thenThrow(new MongoException("cursor unavailable"));
        when(cursor.next()).thenReturn(row());
        assertThat(store.ranges(RING, 1, 2)).containsExactly(
                new SrsCdcCapabilityRange(1, 2, 2, FENCE, Map.of(Op.UPDATE, FULL)));
        verify(cursor).close();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void anUnconfirmedDisableRequiresProofThatTheGrantIsAbsent(boolean exists) {
        when(collection.updateMany(any(Bson.class), any(Bson.class), any(UpdateOptions.class)))
                .thenThrow(new MongoException("write unavailable"));
        when(query.first()).thenReturn(exists ? row() : null);
        assertThat(store.disable(FENCE, 2)).isEqualTo(!exists);
    }

    @Test
    void anUnreadableGrantCannotBeTreatedAsDisabled() {
        when(collection.updateMany(any(Bson.class), any(Bson.class), any(UpdateOptions.class)))
                .thenThrow(new MongoException("write unavailable"));
        when(query.first()).thenThrow(new MongoException("read unavailable"));
        assertThat(store.disable(FENCE, 2)).isFalse();
    }

    @ParameterizedTest
    @ValueSource(strings = {"view", "capped", "timeseries", "collation", "missing-index", "wrong-index", "collated-index", "healthy"})
    void managedInspectionRecognizesIncompatibleEvidenceStorage(String layout) {
        var table = SystemCollections.SRS_CDC_CAPABILITIES;
        var index = table.indexes().getFirst();
        var options = switch (layout) {
            case "capped" -> new Document("capped", true);
            case "timeseries" -> new Document("timeseries", new Document());
            case "collation" -> new Document("collation", new Document("locale", "en"));
            default -> new Document();
        };
        var description = new Document("name", table.collectionName())
                .append("type", layout.equals("view") ? "view" : "collection").append("options", options);
        var metadata = mock(ListCollectionsIterable.class, RETURNS_SELF);
        when(db.withTimeout(anyLong(), any())).thenReturn(db);
        when(db.getName()).thenReturn("cache");
        when(db.listCollections()).thenReturn(metadata);
        when(metadata.iterator()).thenReturn(cursor);
        returnRows(List.of(description));
        var declared = new Document("name", index.indexName()).append("key",
                layout.equals("wrong-index") ? new Document("other", 1) : index.keyDocument());
        if (layout.equals("collated-index")) declared.append("collation", new Document("locale", "en"));
        var indexes = mock(ListIndexesIterable.class, RETURNS_SELF);
        when(collection.listIndexes()).thenReturn(indexes);
        var catalog = new java.util.ArrayList<>(List.of(new Document("name", "_id_").append("key", new Document("_id", 1))));
        if (!layout.equals("missing-index")) catalog.add(declared);
        when(indexes.into(any())).thenReturn(catalog);
        var namespaces = MongoStructureInspection.namespaces(List.of(table), List.of(), java.time.Duration.ofDays(15));
        var differences = MongoStructureInspection.inspect(db, namespaces, new MongoReadBudget(java.time.Duration.ofSeconds(20)));
        assertThat(differences.isEmpty()).isEqualTo(layout.equals("healthy"));
        assertThat(differences.stream().anyMatch(MongoCacheMetadataStructure::missingSrsRangeIndex))
                .isEqualTo(layout.equals("missing-index"));
    }

    @Test
    void evidenceDeclarationDoesNotReadCatalogMetadata() {
        var session = mock(ClientSession.class);
        when(db.listCollections()).thenThrow(new MongoException("metadata unavailable"));
        store.declare(session, RING, 2, FENCE, 19, Map.of(Op.UPDATE, FULL));
        verify(db, never()).listCollections();
        verify(collection, never()).listIndexes();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void onlyDeclaredChangesMayOpenANewScopedGrant(boolean knownUpdate) {
        var session = mock(ClientSession.class);
        var evidence = Map.of(Op.INSERT, FULL, Op.UPDATE, knownUpdate ? FULL : CdcEventCapability.UNKNOWN);
        store.declare(session, RING, 2, FENCE, 19, evidence);
        var pipeline = ArgumentCaptor.<List<? extends Bson>>captor();
        var options = ArgumentCaptor.forClass(UpdateOptions.class);
        var id = row().get("_id", Document.class);
        var expectedFilter = new Document("_id", id);
        if (knownUpdate) {
            expectedFilter.append("_id.cacheIncarnation", new Document("$gte", "cache").append("$lte", "cache"))
                    .append("_id.ring", new Document("$gte", RING).append("$lte", RING));
        }
        verify(collection).updateOne(eq(session), eq(expectedFilter), pipeline.capture(), options.capture());
        assertThat(options.getValue().getHintString()).isEqualTo(knownUpdate ? "srs_capability_range" : null);
        assertThat(options.getValue().isUpsert()).isEqualTo(knownUpdate);
        assertThat(options.getValue().getCollation()).isEqualTo(Collation.builder().locale("simple").build());
        var update = ((Document) pipeline.getValue().getFirst()).get("$set", Document.class);
        // The existing grant must retain its own proof and be frozen when a reader reopens.
        assertThat(update.get("enabled", Document.class).getList("$cond", Object.class))
                .endsWith(false, knownUpdate);
        var declaration = (Document) update.get("capabilities", Document.class).getList("$cond", Object.class).getLast();
        var expected = knownUpdate ? new Document(Op.UPDATE.symbol(),
                new Document("emission", "SUPPORTED").append("before", "FULL")) : new Document();
        assertThat(declaration.get("$literal")).isEqualTo(expected);
    }

    @Test
    void advancingCoverageRequiresTheSameWriterAndTheImmediatelyPrecedingDurablePosition() {
        var session = mock(ClientSession.class);
        store.append(session, RING, 2, FENCE, 20, 23, true);
        var filter = new Document("_id", row().get("_id")).append("formatVersion", 1)
                .append("enabled", true).append("through", 19L);
        var update = ArgumentCaptor.<List<? extends Bson>>captor();
        verify(collection).updateOne(eq(session), eq(filter), update.capture(), any(UpdateOptions.class));
        assertThat(((Document) update.getValue().getFirst()).get("$set", Document.class))
                .containsEntry("through", 23L);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void replacingRowsFreezesTheDeclarationAndNeverWrapsTheRightHandRange(boolean atLimit) {
        long last = atLimit ? Long.MAX_VALUE : 12L;
        var session = mock(ClientSession.class);
        store.append(session, RING, 2, FENCE, 7, last, false);
        var update = ArgumentCaptor.<List<? extends Bson>>captor();
        verify(collection).updateOne(eq(session), eq(new Document("_id", row().get("_id")).append("formatVersion", 1)),
                update.capture(), any(UpdateOptions.class));
        var set = ((Document) update.getValue().getFirst()).get("$set", Document.class);
        assertThat(set).containsEntry("enabled", false).doesNotContainKey("through");
        assertThat(set.get("ranges", Document.class).toJson()).doesNotContain(Long.toString(Long.MIN_VALUE));
    }

    @ParameterizedTest
    @ValueSource(strings = {"missing-id", "replaced-cache", "different-ring"})
    void activeEvidenceRejectsRowsOutsideTheRequestedPhysicalScope(String invalid) {
        var session = mock(ClientSession.class);
        when(collection.find(eq(session), any(Bson.class))).thenReturn(query);
        var other = row();
        switch (invalid) {
            case "missing-id" -> other.remove("_id");
            case "replaced-cache" -> other.get("_id", Document.class).put("cacheIncarnation", "replaced");
            case "different-ring" -> other.get("_id", Document.class).put("ring", "SRS.ORDERS");
            default -> throw new AssertionError(invalid);
        }
        returnRows(List.of(other, row()));
        assertThat(store.active(session, RING, 2, 20))
                .containsExactly(new MongoSrsCdcCapabilities.Active(FENCE, Map.of(Op.UPDATE, FULL)));
        verify(query).limit(2);
    }
}
