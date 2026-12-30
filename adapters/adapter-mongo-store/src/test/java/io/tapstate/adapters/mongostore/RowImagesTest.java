package io.tapstate.adapters.mongostore;

import com.mongodb.MongoClientSettings;
import io.tapstate.core.event.Bytes;
import io.tapstate.core.event.ConvertedValue;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.RowValueError;
import org.bson.BsonDocument;
import org.bson.BsonDocumentReader;
import org.bson.BsonDocumentWriter;
import org.bson.Document;
import org.bson.codecs.DecoderContext;
import org.bson.codecs.DocumentCodec;
import org.bson.codecs.EncoderContext;
import org.bson.types.Decimal128;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Witnesses that a row image survives being stored -- through an actual BSON encode and decode, not
 * through a copy of the map.
 *
 * <p>A row value the source connector converted travels inside a carrier holding the portable value and
 * the name the source's schema gave its column. Two things have to hold, and they fail in opposite ways.
 * BSON has to be able to write the encoded form at all: the carrier is a record whose value component is
 * declared {@code Object}, there is no codec for that, and the write goes down on the first converted row
 * -- loudly. And reading it back has to give the carrier again rather than whatever the encoding happened
 * to be: a row that comes back flattened has lost the declared type, the write side reads exactly that to
 * decide what to rebuild, and the target then writes a key as the text it travelled as -- silently.
 *
 * <p><strong>Every case goes over the wire on purpose.</strong> A round trip that only builds a
 * {@code Document} and reads it back is a copy of a map: the carrier is still the object it always was,
 * so the assertions hold no matter what the encoding does, and the whole class passes against a store
 * that cannot write a single converted row. Encoding into BSON and decoding out of it is what makes the
 * difference observable, and it needs no server to do it.
 */
class RowImagesTest {

    private static final String OID = "650f1a2b3c4d5e6f70819200";

    @Test
    void referenceArraysRoundTripCarriersAndBinaryLeaves() {
        var number = new ConvertedValue(java.math.BigInteger.TEN.pow(38), null, "WideInteger", null, null);
        var binary = new byte[] {1, 2};
        var tagged = new Bytes((byte) 4, new byte[] {7, 8});
        var row = overTheWire(Map.of("v", new Object[] {new Object[] {number}, binary,
                Map.of("items", List.of(binary, tagged))}, "list", List.of(number), "tagged", tagged));
        var array = (Object[]) row.get("v");
        assertThat((Object[]) array[0]).containsExactly(number);
        assertThat(array[1]).isEqualTo(binary);
        var nested = (List<?>) ((Map<?, ?>) array[2]).get("items");
        assertThat(nested.getFirst()).isEqualTo(binary);
        assertThat(nested.getLast()).isEqualTo(tagged);
        assertThat(row).containsEntry("list", List.of(number)).containsEntry("tagged", tagged);
    }

    @Test
    void referenceArrayClocksAreCheckedBeforeBsonEncoding() {
        var clock = new ConvertedValue(java.time.LocalDateTime.MAX, null, "LocalDateTime", null, null);
        assertThatThrownBy(() -> RowImages.toDocument(Map.of("v", new Object[] {clock})))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(RowValueError.LOCAL_DATE_OUT_OF_RANGE);
                    assertThat(failure.args()).containsExactly(Map.entry("targetType", "BSON Date"));
                });
    }

    @Test
    void exactLongCoefficientsNearTheMinimumExponentFitTheBsonWire() {
        for (int sign : List.of(-1, 1)) {
            var value = new BigDecimal(java.math.BigInteger.TEN.pow(55).multiply(java.math.BigInteger.valueOf(sign)), 6177);
            var exact = new ConvertedValue(value, null, "ExactNumber", null, null);
            var normal = new BigDecimal("1.2300");
            var row = RowImages.toDocument(Map.of("n", value, "nested", List.of(exact), "normal", normal));
            var stored = new org.bson.RawBsonDocument(row, new DocumentCodec());
            var read = RowImages.toRow(stored.decode(new DocumentCodec()));
            var expected = value.setScale(6155, java.math.RoundingMode.UNNECESSARY);
            assertThat(read).containsEntry("n", expected).containsEntry("normal", normal)
                    .containsEntry("nested", List.of(new ConvertedValue(expected, null, "ExactNumber", null, null)));
        }
    }

    @Test
    void localClocksRespectBothMillisecondLimitsWithoutLeakingDates() {
        var start = java.time.LocalDateTime.ofInstant(java.time.Instant.ofEpochMilli(Long.MIN_VALUE), java.time.ZoneOffset.UTC);
        var end = java.time.LocalDateTime.ofInstant(java.time.Instant.ofEpochMilli(Long.MAX_VALUE), java.time.ZoneOffset.UTC);
        for (var value : List.of(start, end.plusNanos(999999), start.toLocalDate().plusDays(1), end.toLocalDate())) {
            var clock = new ConvertedValue(value, null, value.getClass().getSimpleName(), null, null);
            var document = new org.bson.RawBsonDocument(RowImages.toDocument(Map.of("t", clock)), new DocumentCodec());
            assertThat(RowImages.toRow(document.decode(new DocumentCodec()))).containsEntry("t", clock);
        }
        for (var value : List.of(start.minusNanos(1), end.plusNanos(1000000), start.toLocalDate(),
                end.toLocalDate().plusDays(1), java.time.LocalDate.MIN, java.time.LocalDate.MAX,
                java.time.LocalDateTime.MIN, java.time.LocalDateTime.MAX)) {
            var clock = new ConvertedValue(value, null, value.getClass().getSimpleName(), null, null);
            assertThatThrownBy(() -> RowImages.toDocument(Map.of("nested", List.of(clock))))
                    .isInstanceOfSatisfying(TapstateException.class, failure -> {
                        assertThat(failure.code()).isEqualTo(RowValueError.LOCAL_DATE_OUT_OF_RANGE);
                        assertThat(failure.args()).containsExactly(Map.entry("targetType", "BSON Date"));
                        assertThat(failure).hasStackTraceContaining("ArithmeticException");
                        assertThat(failure.getMessage()).doesNotContain(value.toString());
                    });
        }
    }

    @Test
    void refusesAnInexactDecimalBeforeBsonCanDiscloseItsValue() {
        for (String text : List.of("1E6145", "1E-6177", "12345678901234567890123456789012345.678")) {
            var decimal = new BigDecimal(text);
            var nested = new ConvertedValue(decimal, null, "ExactNumber", null, null);
            assertThatThrownBy(() -> RowImages.toDocument(Map.of("list", List.of(nested))))
                    .isInstanceOfSatisfying(TapstateException.class, failure -> {
                        assertThat(failure.code()).isEqualTo(RowValueError.DECIMAL_NOT_EXACT);
                        assertThat(failure.getMessage()).doesNotContain(decimal.toString());
                        assertThat(failure.getCause()).isNull();
                    });
        }
        for (String text : List.of("1E6144", "10E-6177", "1234567890123456789012345678901234.000")) {
            var decimal = new BigDecimal(text);
            assertThat((BigDecimal) overTheWire(Map.of("v", decimal)).get("v")).isEqualByComparingTo(decimal);
        }
    }

    @Test
    void codecMetadataAndNanosecondsSurviveTheStoredRowImage() {
        var instant = java.time.Instant.parse("2021-11-22T00:08:03.849711123Z");
        var value = new ConvertedValue(instant, "timestamp(9)", "TapDateTimeValue",
                "{\"fraction\":9,\"withTimeZone\":true}", "{\"seconds\":1637539683,\"nano\":849711123}");
        assertThat(overTheWire(Map.of("stamp", value))).containsEntry("stamp", value);
    }

    @Test
    void nestedConversionMetadataSurvivesTheStoredRowImage() {
        var value = new ConvertedValue("payload", "varchar(30)", "TapStringValue", "{\"bytes\":30}", null);
        Map<String, Object> row = Map.of("object", Map.of("value", value), "array", List.of(value));
        assertThat(overTheWire(row)).isEqualTo(row);
    }

    @Test
    void aNullMarkerCannotDistinguishAnExistingUserDocumentFromALostPayload() {
        String payload = "__tapstate_carried";
        String kind = "__tapstate_valueKind";
        var user = new Document(payload, null).append(kind, "Int32");
        var unknown = new Document(payload, null).append(kind, "FutureNumber");
        var ordinary = new Document("qty", null).append("name", "order");
        var row = Map.<String, Object>of("items", List.of(user, unknown, ordinary),
                "typed", new ConvertedValue(7L, null, "FutureNumber", null, null));
        assertThat(overTheWire(row)).isEqualTo(row);

        var stored = RowImages.toDocument(Map.of("item", new ConvertedValue(25L, null, "Int32", null, null)));
        stored.get("item", Document.class).put(payload, null);
        var codec = new DocumentCodec();
        var userBytes = new org.bson.RawBsonDocument(RowImages.toDocument(Map.of("item", user)), codec);
        var damagedBytes = new org.bson.RawBsonDocument(stored, codec);
        assertThat(userBytes.getByteBuffer().asNIO()).isEqualTo(damagedBytes.getByteBuffer().asNIO());
        assertThat(RowImages.toRow(userBytes.decode(codec))).containsEntry("item", user);

        stored.get("item", Document.class).put(payload, 2147483648L);
        assertThatThrownBy(() -> RowImages.toRow(stored)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void omitOnlyNullCarrierDescriptionsAndReadOlderExplicitNulls() {
        String type = "__tapstate_typeDescription";
        String temporal = "__tapstate_temporalDescription";
        var narrow = new ConvertedValue(25L, null, "Int32", null, null);
        var text = new ConvertedValue("v", "varchar", "TapStringValue", "", null);
        var time = new ConvertedValue(42L, null, "FutureKind", null, "");
        var user = new Document(type, null).append(temporal, "");
        Map<String, Object> row = Map.of("qty", narrow, "array", List.of(text), "object", Map.of("t", time),
                "user", user, "untyped", new ConvertedValue("v", null, null, "descriptor", null));
        var document = RowImages.toDocument(row);
        assertThat(document.get("qty", Document.class)).doesNotContainKeys(type, temporal);
        assertThat(document.getList("array", Document.class).getFirst()).containsEntry(type, "").doesNotContainKey(temporal);
        assertThat(document.get("object", Document.class).get("t", Document.class))
                .containsEntry(temporal, "").doesNotContainKey(type);
        assertThat(document.get("user")).isEqualTo(user);
        assertThat(overTheWire(row)).isEqualTo(row);

        var legacy = new Document("__tapstate_carried", 25L).append("__tapstate_valueKind", "Int32")
                .append(type, null).append(temporal, null);
        assertThat(RowImages.toRow(new Document("qty", legacy))).containsEntry("qty", narrow);
    }

    @Test
    void exactWideIntegersAndLocalClocksSurviveTheStoredRowImage() {
        var local = java.time.LocalDateTime.parse("2026-11-01T01:30:12.123456789");
        var values = List.of(new ConvertedValue(java.math.BigInteger.TEN.pow(6144), null, "WideInteger", null, null),
                new ConvertedValue(local, null, "LocalDateTime", null, null),
                new ConvertedValue(local.toLocalDate(), null, "LocalDate", null, null),
                new ConvertedValue(local.toLocalTime(), null, "LocalTime", null, null),
                new ConvertedValue(java.time.OffsetTime.parse("12:34:56.123456789+05:45"), null, "OffsetTime", null, null),
                new ConvertedValue(local.toInstant(java.time.ZoneOffset.UTC), null, "ZonedDateTime", "Asia/Tokyo", null));
        Map<String, Object> row = Map.of("items", values, "nested", Map.of("items", values));
        assertThat(overTheWire(row)).isEqualTo(row);
    }

    @Test
    void distinctNestedMapKeysSurviveTheStoredRowImage() {
        Map<Object, Object> nested = new LinkedHashMap<>();
        nested.put(7, "number-key");
        nested.put("7", "text-key");
        Map<String, Object> row = Map.of("dict", nested);

        assertThatThrownBy(() -> overTheWire(row))
                .as("Non-string keys must be refused before the row-image BSON round trip loses an entry")
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(RowValueError.NON_STRING_MAP_KEY);
                    assertThat(failure.args()).containsExactlyInAnyOrderEntriesOf(
                            Map.of("path", "$/dict", "keyType", "java.lang.Integer"));
                });
        assertThat(nested).hasSize(2).containsEntry(7, "number-key").containsEntry("7", "text-key");
    }

    @Test
    void aCarriedValueSurvivesWithTheTypeItsColumnWasDeclaredAs() {
        Map<String, Object> read = overTheWire(Map.of("_id", new ConvertedValue(OID, "OBJECT_ID")));

        assertThat(read.get("_id"))
                .as("the declared type is the whole reason the carrier exists -- the target's way back "
                        + "reads it to decide whether to rebuild a key or write the text it travelled as")
                .isEqualTo(new ConvertedValue(OID, "OBJECT_ID"));
    }

    @Test
    void aCarrierNestedInsideADocumentSurvives() {
        Map<String, Object> read =
                overTheWire(Map.of("doc", Map.of("key", new ConvertedValue(OID, "OBJECT_ID"))));

        assertThat(read.get("doc"))
                .as("a document's own fields are converted just as top-level columns are, so an encoding "
                        + "that only looks at the top level leaves a carrier inside the document")
                .isEqualTo(Map.of("key", new ConvertedValue(OID, "OBJECT_ID")));
    }

    @Test
    void aCarrierNestedInsideAnArraySurvives() {
        Map<String, Object> read =
                overTheWire(Map.of("tags", List.of(new ConvertedValue(OID, "OBJECT_ID"))));

        assertThat(read.get("tags")).isEqualTo(List.of(new ConvertedValue(OID, "OBJECT_ID")));
    }

    @Test
    void aCarrierTheSchemaNamedNoTypeForComesBackWithNone() {
        Map<String, Object> read = overTheWire(Map.of("nested", new ConvertedValue("v", null)));

        assertThat(read.get("nested")).isEqualTo(new ConvertedValue("v", null));
        assertThat(((ConvertedValue) read.get("nested")).originType())
                .as("null and a type spelled with no characters must not arrive as the same answer -- the "
                        + "target's way back tests this")
                .isNull();
    }

    @Test
    void aCarriedBinaryValueSurvivesWithItsTag() {
        Map<String, Object> read = overTheWire(
                Map.of("blob", new ConvertedValue(new Bytes((byte) 4, new byte[] {1, 2, 3}), "UUID")));

        assertThat(read.get("blob"))
                .as("a target of the same kind writes the tag back, and bytes arriving tagged as the "
                        + "default are a different column from the one that was read")
                .isEqualTo(new ConvertedValue(new Bytes((byte) 4, new byte[] {1, 2, 3}), "UUID"));
    }

    @Test
    void aCarriedBinaryTaggedTheWayBsonTagsAPlainOneStillComesBackAsBytes() {
        Map<String, Object> read = overTheWire(
                Map.of("blob", new ConvertedValue(new Bytes((byte) 0, new byte[] {9}), "BINARY")));

        assertThat(read.get("blob"))
                .as("BSON hands a binary of that one tag back as a plain byte array rather than as a "
                        + "binary, so a decode that reads the tag off the binary loses this case alone")
                .isEqualTo(new ConvertedValue(new Bytes((byte) 0, new byte[] {9}), "BINARY"));
    }

    @Test
    void aCarriedExactDecimalComesBackAsAPortableBigDecimal() {
        BigDecimal exact = new BigDecimal("1234567890.123456789012345678901234");

        Map<String, Object> read = overTheWire(
                Map.of("amount", new ConvertedValue(exact, "DECIMAL128")));

        assertThat(read.get("amount"))
                .as("the durable log must not replace a portable decimal with its own driver type")
                .isEqualTo(new ConvertedValue(exact, "DECIMAL128"));
        assertThat(((ConvertedValue) read.get("amount")).value())
                .isInstanceOf(BigDecimal.class)
                .isNotInstanceOf(Decimal128.class);
    }

    @Test
    void aBareDriverDecimalComesBackAsThePortableFormOfTheSameNumber() {
        Decimal128 bare = Decimal128.parse("1234567890.123456789012345678901234");

        Map<String, Object> read = overTheWire(new LinkedHashMap<>(Map.of("amount", bare)));

        // A driver decimal the source connector registered no conversion for travels bare, so the log
        // is handed the driver's own object. It does not come back as one, and that is deliberate
        // rather than incidental: no driver type escapes this module, where the target's own class
        // loader cannot read it. What comes back is the same number in its portable form, so a change
        // read out of the log equals the one still in the ring as a number and not as an object.
        assertThat(read.get("amount"))
                .isInstanceOf(BigDecimal.class)
                .isNotInstanceOf(Decimal128.class)
                .isEqualTo(bare.bigDecimalValue());
    }

    @Test
    void aBareDecimal128SpecialValueComesBackAsThePortableDouble() {
        // The same bare lane, for the values with no exact decimal form at all: NaN, an infinity and
        // negative zero. Asking one of those for its decimal value throws rather than answering, which
        // would take the reload of a stored change down instead of giving the row back. A converted
        // special value never arrives here - it keeps the connector's own double at the read boundary,
        // and BSON writes that as a double.
        Map<String, Object> read = overTheWire(new LinkedHashMap<>(Map.of(
                "nan", Decimal128.NaN,
                "infinite", Decimal128.POSITIVE_INFINITY,
                "negativeZero", Decimal128.NEGATIVE_ZERO)));

        assertThat(read.get("nan")).isEqualTo(Double.NaN);
        assertThat(read.get("infinite")).isEqualTo(Double.POSITIVE_INFINITY);
        assertThat(read.get("negativeZero")).isEqualTo(-0.0d);
    }

    @Test
    void aRowThatMetNoConversionIsUnchanged() {
        Map<String, Object> row = Map.of("id", 1, "amount", "10.00");

        assertThat(overTheWire(row))
                .as("the ordinary row is every row on a source whose keys the connector does not convert")
                .isEqualTo(row);
    }

    @Test
    void anOrdinaryNestedDocumentIsNotMistakenForACarrier() {
        Map<String, Object> row = Map.of("doc", Map.of("value", "v", "originType", "OBJECT_ID"));

        assertThat(overTheWire(row))
                .as("a source's own document may have fields spelled like a carrier's, and reading one "
                        + "back as a carrier would hand the write side a type nobody declared")
                .isEqualTo(row);
    }

    /**
     * One row image encoded and decoded exactly the way the driver does on the way to the wire and back.
     *
     * <p>{@code Document.toBsonDocument} is deliberately not used: it returns a wrapper that encodes only
     * when something reads it, so a test that merely builds one passes while the encoding it was meant to
     * exercise never runs.
     */
    private static Map<String, Object> overTheWire(Map<String, Object> row) {
        DocumentCodec codec = new DocumentCodec(MongoClientSettings.getDefaultCodecRegistry());
        BsonDocument wire = new BsonDocument();
        codec.encode(new BsonDocumentWriter(wire), RowImages.toDocument(row),
                EncoderContext.builder().build());
        return RowImages.toRow(
                codec.decode(new BsonDocumentReader(wire), DecoderContext.builder().build()));
    }
}
