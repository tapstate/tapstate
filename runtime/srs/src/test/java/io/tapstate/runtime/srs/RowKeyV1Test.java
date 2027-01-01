package io.tapstate.runtime.srs;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.tapstate.core.event.Bytes;
import io.tapstate.core.event.ConvertedValue;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TimeZone;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class RowKeyV1Test {
    private static final HexFormat HEX = HexFormat.of();
    private static final String VALUE_ROW = "0e000000010000000176";

    @Test
    void pinsTheVersionedRowBytesAndDigest() {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("z", null);
        row.put("n", 1);
        assertThat(HEX.formatHex(RowKeyV1.encode(row)))
                .isEqualTo("0e00000002000000016e020000000101000000017a00");
        assertThat(HEX.formatHex(RowKeyV1.digest(row)))
                .isEqualTo("7ddfde8f1fb343bff525e257f3669f2cdf64a4e40e3bece90f402537151e5769");
    }

    @Test
    void equivalentNestedMapsShareAnIdentityRegardlessOfInsertionOrder() {
        Map<String, Object> first = new LinkedHashMap<>();
        first.put("z", new BigDecimal("1.00"));
        first.put("a", List.of(1, Map.of("x", true)));
        Map<String, Object> second = new LinkedHashMap<>();
        second.put("a", List.of(1L, Map.of("x", true)));
        second.put("z", new BigDecimal("1.0"));
        assertThat(RowKeyV1.digest(Map.of("nested", first)))
                .isEqualTo(RowKeyV1.digest(Map.of("nested", second)));
    }

    @Test
    void normalizesIntegerWidthsAndDecimalScalesWithoutLosingPrecision() {
        assertValue((byte) 1, "020000000101");
        assertValue((short) 1, "020000000101");
        assertValue(1L, "020000000101");
        assertValue(new ConvertedValue(1L, null, "Int32", null, null), "020000000101");
        assertValue(BigInteger.ONE, "020000000101");
        assertValue(BigInteger.ZERO, "020000000100");
        assertValue(new BigInteger("9007199254740993"), "020000000720000000000001");
        assertValue(BigInteger.valueOf(-129), "0200000002ff7f");
        assertValue(new BigDecimal("1.00"), "03000000000000000101");
        assertValue(new BigDecimal("0.000"), "03000000000000000100");
        assertValue(new BigDecimal("1000"), "03fffffffd0000000101");
        assertThat(RowKeyV1.digest(Map.of("v", 1))).isNotEqualTo(RowKeyV1.digest(Map.of("v", new BigDecimal("1.0"))));
        assertThat(RowKeyV1.digest(Map.of("v", 1))).isNotEqualTo(RowKeyV1.digest(Map.of("v", "1")));
    }

    @Test
    void pinsFloatWidthsSignedZerosInfinityAndCanonicalNan() {
        assertValue(1.5f, "043fc00000");
        assertValue(1.5d, "053ff8000000000000");
        assertValue(-0.0f, "0480000000");
        assertValue(0.0f, "0400000000");
        assertValue(-0.0d, "058000000000000000");
        assertValue(0.0d, "050000000000000000");
        assertValue(Float.POSITIVE_INFINITY, "047f800000");
        assertValue(Double.NEGATIVE_INFINITY, "05fff0000000000000");
        assertValue(Float.intBitsToFloat(0x7fa12345), "047fc00000");
        assertValue(Double.longBitsToDouble(0x7ff123456789abcdL), "057ff8000000000000");
    }

    @Test
    void encodesNullBooleanTextAndBinaryWithoutNormalization() {
        Map<String, Object> nullRow = new LinkedHashMap<>();
        nullRow.put("v", null);
        assertThat(HEX.formatHex(RowKeyV1.encode(nullRow))).isEqualTo(VALUE_ROW + "00");
        assertThat(RowKeyV1.digest(nullRow)).isNotEqualTo(RowKeyV1.digest(Map.of()));
        assertValue(true, "0101");
        assertValue(false, "0100");
        assertValue("a ", "06000000026120");
        assertValue("\u00e9", "0600000002c3a9");
        assertValue("e\u0301", "060000000365cc81");
        assertValue(new byte[] {1, 2}, "0700000000020102");
        assertValue(new Bytes((byte) 4, new byte[] {1, 2}), "0704000000020102");
    }

    @Test
    void pinsAllTemporalAndIdentifierTags() {
        assertValue(LocalDate.ofEpochDay(-1), "08ffffffffffffffff");
        assertValue(LocalTime.ofNanoOfDay(1), "090000000000000001");
        assertValue(LocalDateTime.of(LocalDate.ofEpochDay(1), LocalTime.ofNanoOfDay(2)),
                "0a00000000000000010000000000000002");
        assertValue(Instant.ofEpochSecond(-1, 2), "0bffffffffffffffff00000002");
        assertValue(UUID.fromString("00112233-4455-6677-8899-aabbccddeeff"), "0c00112233445566778899aabbccddeeff");
        assertValue(new RowKeyV1.ObjectId(HEX.parseHex("00112233445566778899aabb")), "0d00112233445566778899aabb");
        Instant instant = Instant.ofEpochSecond(-1, 2);
        assertThat(RowKeyV1.digest(Map.of("v", instant.atOffset(ZoneOffset.ofHours(8)))))
                .isEqualTo(RowKeyV1.digest(Map.of("v", instant)));
        assertThat(RowKeyV1.digest(Map.of("v", instant.atZone(ZoneOffset.ofHours(-5)))))
                .isEqualTo(RowKeyV1.digest(Map.of("v", instant)));
    }

    @Test
    void independentlyReadObjectIdsCompareByTheirOriginalBytes() {
        byte[] bytes = HEX.parseHex("00112233445566778899aabb");
        var first = new RowKeyV1.ObjectId(bytes);
        var second = new RowKeyV1.ObjectId(bytes.clone());
        bytes[0] = 1;
        assertThat(first).isEqualTo(second).hasSameHashCodeAs(second);
        assertThat(first).isNotEqualTo(new RowKeyV1.ObjectId(bytes));
        assertThat(first.bytes()).containsExactly(second.bytes());
        assertThat(first.toString()).doesNotContain("00112233445566778899aabb");
    }

    @Test
    void sortsNestedObjectNamesByUnsignedUtf8AndKeepsArrayOrder() {
        Map<String, Object> nested = new LinkedHashMap<>();
        nested.put("\ud800\udc00", true);
        nested.put("\ue000", false);
        assertValue(nested, "0e0000000200000003ee8080010000000004f09080800101");
        assertValue(List.of(1, "a"), "0f00000002020000000101060000000161");
        assertThat(RowKeyV1.digest(Map.of("v", List.of(1, 2))))
                .isNotEqualTo(RowKeyV1.digest(Map.of("v", List.of(2, 1))));
        assertThat(RowKeyV1.digest(Map.of("v", new Object[] {1, "a"})))
                .isEqualTo(RowKeyV1.digest(Map.of("v", List.of(1, "a"))));
    }

    @Test
    void preparedFieldsStillRespectSparseAndDynamicObjects() {
        RowKeyV1 encoder = RowKeyV1.forFields(List.of("z", "a"));
        for (Map<String, ?> row : List.of(Map.of("z", 1, "a", 2), Map.of("z", 1), Map.of("b", 3, "a", 2))) {
            assertThat(encoder.key(row)).isEqualTo(RowKeyV1.digest(row));
        }
        assertThatThrownBy(() -> RowKeyV1.forFields(List.of("a", "a")))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void retainsLogicalFloatKindWhenPortablePayloadIsDouble() {
        assertValue(new ConvertedValue(1.5d, "float", "TapFloatValue", null, null), "043fc00000");
        assertValue(new ConvertedValue(1.5d, "double", "TapDoubleValue", null, null), "053ff8000000000000");
        assertValue(new ConvertedValue("text", "varchar"), "060000000474657874");
    }

    @Test
    void preservesTheObjectIdTypeOfAConnectorConvertedValue() {
        String hex = "00112233445566778899aabb";
        assertValue(new ConvertedValue(hex, "OBJECT_ID"), "0d" + hex);
        assertThat(RowKeyV1.digest(Map.of("v", new ConvertedValue(hex, "OBJECT_ID"))))
                .isNotEqualTo(RowKeyV1.digest(Map.of("v", hex)));
    }

    @Test
    void rejectsAnUnadaptedValueWithItsFieldAndTypeWithoutUsingItsString() {
        Object unknown = new Object() {
            @Override public String toString() { throw new AssertionError("string conversion must not be called"); }
        };
        assertThatThrownBy(() -> RowKeyV1.digest(Map.of("a/b", List.of(unknown))))
                .isInstanceOfSatisfying(RowKeyV1.UnsupportedValueException.class, error -> {
                    assertThat(error.path()).isEqualTo("$/a~1b/0");
                    assertThat(error.logicalType()).isEqualTo(unknown.getClass().getName());
                });
        assertThatThrownBy(() -> RowKeyV1.digest(Map.of("v",
                new ConvertedValue(Instant.EPOCH, "date", "TapDateValue", null, "{}"))))
                .isInstanceOfSatisfying(RowKeyV1.UnsupportedValueException.class,
                        error -> assertThat(error.logicalType()).isEqualTo("TapDateValue"));
    }

    @Test
    void producesTheSameIdentityAcrossDefaultLocaleAndTimezone() {
        Locale originalLocale = Locale.getDefault();
        TimeZone originalZone = TimeZone.getDefault();
        var row = Map.of("I", LocalDateTime.of(2020, 2, 3, 4, 5, 6), "text", " i ");
        byte[] expected = RowKeyV1.digest(row);
        try {
            Locale.setDefault(Locale.forLanguageTag("tr-TR"));
            TimeZone.setDefault(TimeZone.getTimeZone("Pacific/Honolulu"));
            assertThat(RowKeyV1.digest(row)).isEqualTo(expected);
            TimeZone.setDefault(TimeZone.getTimeZone("Asia/Shanghai"));
            assertThat(RowKeyV1.digest(row)).isEqualTo(expected);
        } finally {
            Locale.setDefault(originalLocale);
            TimeZone.setDefault(originalZone);
        }
    }

    private static void assertValue(Object value, String payload) {
        assertThat(HEX.formatHex(RowKeyV1.encode(Map.of("v", value)))).isEqualTo(VALUE_ROW + payload);
    }
}
