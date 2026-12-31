package io.tapstate.adapters.pdk;

import static org.assertj.core.api.Assertions.assertThat;

import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.type.TapDouble;
import io.tapdata.entity.schema.type.TapFloat;
import io.tapdata.entity.schema.type.TapNumber;
import io.tapdata.entity.schema.value.TapNumberValue;
import io.tapdata.entity.schema.value.TapRawValue;
import io.tapstate.spi.sink.internal.DocumentIdentity;
import io.tapstate.core.event.ConvertedValue;
import io.tapstate.core.event.Envelope;
import io.tapstate.spi.sink.TargetTable;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class CopyNumericTypeTest {
    private final TapCodecsRegistry codecs = new TapCodecsRegistry();

    @Test
    void snapshotAndCdcKeepSourceBoxesWithoutChangingLogicalValues() {
        for (Number n : List.<Number>of(Byte.MIN_VALUE, Byte.MAX_VALUE, Short.MIN_VALUE, Short.MAX_VALUE,
                Integer.MIN_VALUE, Integer.MAX_VALUE, Long.MIN_VALUE, Long.MAX_VALUE,
                BigInteger.valueOf(Long.MIN_VALUE), BigInteger.valueOf(Long.MAX_VALUE),
                Float.MIN_VALUE, Float.MAX_VALUE, -Float.MAX_VALUE, -0.0f, 0.1f, Float.NaN,
                Float.NEGATIVE_INFINITY, Float.POSITIVE_INFINITY, 0.1d, new BigDecimal("1.2300"))) {
            var input = Map.<String, Object>of("n", n, "items", List.of(n, Map.of("n", n)));
            var event = TapInsertRecordEvent.create().table("items").after(input);
            for (var row : List.of(TapEventCodec.decodeSnapshotRow(event, codecs, Map.of()),
                    TapEventCodec.decodeChange(event, codecs, Map.of()))) {
                var written = ((TapInsertRecordEvent) TapEventCodec.encode(row, codecs)).getAfter();
                assertThat(written).as("source %s", n.getClass().getSimpleName()).isEqualTo(input);
            }
        }
    }

    @Test
    void equalNumbersKeepTheirIndividualWidthsOnBothUpdateImages() {
        var mixed = List.of((byte) 1, (short) 1, 1, 1L, BigInteger.ONE, 1f, 1d);
        var event = TapUpdateRecordEvent.create().table("items")
                .before(Map.of("n", (byte) 1, "values", mixed)).after(Map.of("n", (short) 1, "values", mixed.reversed()));
        var change = TapEventCodec.decodeChange(event, codecs, Map.of());
        assertThat(ConvertedValue.unwrap(change.before().get("values"))).isEqualTo(List.of(1L, 1L, 1L, 1L, 1L, 1d, 1d));
        var result = (TapUpdateRecordEvent) TapEventCodec.encode(change, codecs);
        assertThat(result.getBefore()).isEqualTo(event.getBefore());
        assertThat(result.getAfter()).isEqualTo(event.getAfter());
    }

    @Test
    void concretePdkFloatingCodecsRetainTheirOwnPrecisionAndCarrier() {
        var table = new TapTable("items");
        table.add(new TapField("single", "real").tapType(new TapFloat()));
        table.add(new TapField("wide", "double").tapType(new TapDouble()));
        table.add(new TapField("ordinary", "number").tapType(new TapNumber().bit(16).scale(0)));
        var event = TapInsertRecordEvent.create().table("items").after(Map.of("single", 0.1f, "wide", 0.1f, "ordinary", (short) 25));
        var decoded = TapEventCodec.decodeSnapshotRow(event, codecs, PdkRowSchema.of(table));
        assertThat(((ConvertedValue) decoded.after().get("single")).valueKind()).isEqualTo("TapFloatValue");
        assertThat(((ConvertedValue) decoded.after().get("wide")).valueKind()).isEqualTo("TapDoubleValue");
        var result = (TapInsertRecordEvent) TapEventCodec.encode(decoded, new PdkValueConversions(codecs), table.getNameFieldMap());
        assertThat(result.getAfter()).containsEntry("single", 0.1f).containsEntry("wide", (double) 0.1f)
                .containsEntry("ordinary", (short) 25);
    }

    @Test
    void anExistingCustomScalarCodecKeepsItsNormalizedPayloadAndReverseConversion() {
        codecs.registerToTapValue(Short.class, (value, type) -> new TapRawValue(value));
        codecs.registerFromTapValue(TapRawValue.class, value -> "registered:" + value.getValue());
        var event = TapInsertRecordEvent.create().table("items").after(Map.of("n", (short) 25));
        var decoded = TapEventCodec.decodeChange(event, codecs, Map.of());
        var carrier = (ConvertedValue) decoded.after().get("n");
        assertThat(carrier.valueKind()).isEqualTo("TapRawValue");
        assertThat(carrier.value()).isEqualTo(25L);
        assertThat(((TapInsertRecordEvent) TapEventCodec.encode(decoded, codecs)).getAfter()).containsEntry("n", "registered:25");
    }

    @Test
    void allIntegerWidthsAgreeOnDocumentLookupAndStillVerifyTheirNativeKeys() {
        var plan = new TargetIdentityPlan("automatic", "generated-target-identity",
                new TargetTable("items", List.of()), "_id", "original", List.of("original"), false, true);
        for (Number number : List.<Number>of((byte) 25, (short) 25, 25, 25L, BigInteger.valueOf(25))) {
            var event = TapUpdateRecordEvent.create().table("items").before(Map.of("_id", number)).after(Map.of("_id", 25L));
            var change = TargetIdentityProjection.apply(plan, TapEventCodec.decodeChange(event, codecs, Map.of()));
            assertThat(MongoIdentityKeys.key(plan, change.before())).isEqualTo(MongoIdentityKeys.key(plan, change.after()));
            var result = (TapUpdateRecordEvent) TapEventCodec.encode(change, codecs);
            MongoIdentityKeys.verifyEncoded(new PdkValueConversions(codecs), plan, change, result);
            assertThat(result.getBefore()).containsEntry("original", number);
        }
    }

    @Test
    void numericWrappersCompareExactlyWithinTheirOriginalMetadata() {
        for (Number n : List.<Number>of((byte) 25, (short) 25, 25, BigInteger.valueOf(25))) {
            assertThat(DocumentIdentity.same(key(new TapRawValue(n)), key(new TapRawValue(25L)))).isTrue();
        }
        assertThat(DocumentIdentity.same(key(new TapRawValue(1.5f)), key(new TapRawValue(1.5d)))).isTrue();
        assertThat(DocumentIdentity.same(key(new TapRawValue(1)), key(new TapRawValue(2L)))).isFalse();
        assertThat(DocumentIdentity.same(key(new TapRawValue(1)), key(TapNumberValue.ofNumber(1L)))).isFalse();
        var exact = key(TapNumberValue.ofNumber(25L));
        assertThat(DocumentIdentity.same(exact, key(TapNumberValue.ofNumber(BigInteger.valueOf(25))))).isTrue();
        assertThat(DocumentIdentity.same(exact, key(TapNumberValue.ofNumber(new BigDecimal("25.00"))))).isTrue();
        assertThat(DocumentIdentity.same(exact, key(new TapNumberValue(25d)))).isTrue();
        var large = key(TapNumberValue.ofNumber(9007199254740993L));
        assertThat(DocumentIdentity.same(large, key(TapNumberValue.ofNumber(9007199254740992L)))).isFalse();
        assertThat(DocumentIdentity.same(large, key(new TapNumberValue(9007199254740992d)))).isFalse();
        assertThat(DocumentIdentity.same(key(TapNumberValue.ofNumber(new BigDecimal("0.1"))),
                key(new TapNumberValue(0.1d)))).isFalse();
        assertThat(DocumentIdentity.same(key(TapNumberValue.ofNumber(0L)), key(new TapNumberValue(-0.0d)))).isFalse();
    }

    private Object key(Object value) {
        var input = TapInsertRecordEvent.create().table("t").after(Map.of("_id", value));
        return TapEventCodec.decodeChange(input, codecs, Map.of()).after().get("_id");
    }

    @Test
    void oldInt32MarkersAndUnmarkedValuesRemainReadable() {
        var row = Envelope.insert(1L, "items", Map.of("n", new ConvertedValue(25L, null, "Int32", null, null),
                "wide", 25L, "approximate", 0.5d, "old", new ConvertedValue(1L, "Int8")), null);
        var written = (TapInsertRecordEvent) TapEventCodec.encode(row, codecs);
        assertThat(written.getAfter()).isEqualTo(Map.of("n", 25, "wide", 25L, "approximate", 0.5d, "old", 1L));
    }
}
