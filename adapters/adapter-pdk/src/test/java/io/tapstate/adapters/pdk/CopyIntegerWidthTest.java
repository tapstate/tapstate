package io.tapstate.adapters.pdk;

import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapstate.core.event.Envelope;
import io.tapstate.spi.sink.TargetTable;
import org.bson.Document;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class CopyIntegerWidthTest {
    private final TapCodecsRegistry codecs = new TapCodecsRegistry();
    private static final Map<String, String> TYPES = Map.of("qty", "long");

    @Test
    void snapshotKeepsEachDocumentsIntegerWidth() {
        for (Number qty : List.<Number>of(25, 25L, Integer.MIN_VALUE, Integer.MAX_VALUE,
                Long.MIN_VALUE, Long.MAX_VALUE)) {
            var source = row(qty);
            var read = TapEventCodec.decodeSnapshotRow(insert(source), codecs, TYPES);
            assertBson(source, written(read));
        }
    }

    @Test
    void cdcInsertPreservesNestedIntegers() {
        var source = row(25L);
        var change = TapEventCodec.decodeChange(insert(source), codecs, TYPES);
        assertBson(source, written(change));
    }

    @Test
    void cdcUpdatePreservesBothImagesEvenWhenOnlyTheWidthChanges() {
        var before = row(25);
        var after = row(25L);
        var event = TapUpdateRecordEvent.create().table("items").before(before).after(after);
        var change = TapEventCodec.decodeChange(event, codecs, TYPES);
        var written = (TapUpdateRecordEvent) TapEventCodec.encode(change, codecs);
        assertBson(before, written.getBefore());
        assertBson(after, written.getAfter());
    }

    @Test
    void equivalentWidthsUseTheSameLookupKeyAndValidateTheirActualEncodedType() {
        var plan = new TargetIdentityPlan("automatic", "generated-target-identity",
                new TargetTable("items", List.of()), "_id", "original", List.of("original"), false, true);
        var update = TapUpdateRecordEvent.create().table("items")
                .before(Map.of("_id", 25)).after(Map.of("_id", 25L));
        var projected = TargetIdentityProjection.apply(plan, TapEventCodec.decodeChange(update, codecs, TYPES));
        assertThat(MongoIdentityKeys.key(plan, projected.before()))
                .isEqualTo(MongoIdentityKeys.key(plan, projected.after()));
        var encoded = (TapUpdateRecordEvent) TapEventCodec.encode(projected, codecs);
        MongoIdentityKeys.verifyEncoded(new PdkValueConversions(codecs), plan, projected, encoded);
        assertThat(encoded.getBefore()).containsEntry("original", 25);
        assertThat(encoded.getAfter()).containsEntry("original", 25L);
    }

    @Test
    void aPreviouslyNormalizedLongWithoutWidthInformationStaysLong() {
        var old = Map.<String, Object>of("qty", 25L);
        assertBson(old, written(Envelope.insert(1L, "items", old, null)));
    }

    private static Map<String, Object> row(Number qty) {
        return Map.of("qty", qty, "nested", Map.of("qty", qty),
                "items", List.of(25, 25L, Map.of("qty", qty)));
    }

    private static TapInsertRecordEvent insert(Map<String, Object> source) {
        return TapInsertRecordEvent.create().table("items").after(source);
    }

    private Map<String, Object> written(Envelope event) {
        return ((TapInsertRecordEvent) TapEventCodec.encode(event, codecs)).getAfter();
    }

    private static void assertBson(Map<String, Object> source, Map<String, Object> target) {
        assertThat(new Document(target).toBsonDocument()).isEqualTo(new Document(source).toBsonDocument());
    }
}
