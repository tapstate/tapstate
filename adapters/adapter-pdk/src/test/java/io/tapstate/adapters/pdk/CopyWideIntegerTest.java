package io.tapstate.adapters.pdk;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.schema.type.TapNumber;
import io.tapdata.entity.schema.type.TapType;
import io.tapdata.entity.schema.value.TapValue;
import io.tapdata.entity.schema.value.TapNumberValue;
import io.tapdata.entity.schema.value.TapRawValue;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.ConvertedValue;
import io.tapstate.core.event.RowValueError;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.List;
import java.util.Map;
import org.bson.types.Decimal128;
import org.junit.jupiter.api.Test;

class CopyWideIntegerTest {
    private final TapCodecsRegistry codecs = new TapCodecsRegistry();

    @Test
    void widerIntegersUseAnExactDecimalOnlyAtTheTarget() {
        for (var n : List.of(BigInteger.ONE.shiftLeft(63), BigInteger.ONE.shiftLeft(63).negate().subtract(BigInteger.ONE),
                BigInteger.TEN.pow(34).subtract(BigInteger.ONE), BigInteger.TEN.pow(38), BigInteger.TEN.pow(6144),
                BigInteger.TEN.pow(34).subtract(BigInteger.ONE).multiply(BigInteger.TEN.pow(6111)).negate())) {
            var raw = Map.<String, Object>of("v", n, "nested", List.of(Map.of("v", n)));
            var input = TapInsertRecordEvent.create().table("items").after(raw);
            for (var image : List.of(TapEventCodec.decodeSnapshotRow(input, codecs, Map.of()),
                    TapEventCodec.decodeChange(input, codecs, Map.of()))) {
                assertThat(ConvertedValue.unwrapRow(image.after())).isEqualTo(raw);
                var out = ((TapInsertRecordEvent) TapEventCodec.encode(image, codecs)).getAfter();
                var decimal = new BigDecimal(n);
                assertThat(out).containsEntry("v", decimal).containsEntry("nested", List.of(Map.of("v", decimal)));
                assertThat(new Decimal128(decimal).bigDecimalValue().toBigIntegerExact()).isEqualTo(n);
            }
        }
    }

    @Test
    void rejectUnrepresentableIntegersAtCaptureWithoutDisclosingTheRow() {
        for (var n : List.of(BigInteger.TEN.pow(34).add(BigInteger.ONE), BigInteger.TEN.pow(6145))) {
            for (var value : List.of(n, n.negate())) {
                var raw = Map.<String, Object>of("secret", "must-not-appear", "nested", List.of(Map.of("key", value)));
                var insert = TapInsertRecordEvent.create().table("items").after(raw);
                var update = TapUpdateRecordEvent.create().table("items").before(raw).after(Map.of("v", 1));
                assertThatThrownBy(() -> TapEventCodec.decodeSnapshotRow(insert, codecs, Map.of()))
                        .isInstanceOfSatisfying(TapstateException.class, CopyWideIntegerTest::refused);
                assertThatThrownBy(() -> TapEventCodec.decodeChange(insert, codecs, Map.of()))
                        .isInstanceOfSatisfying(TapstateException.class, CopyWideIntegerTest::refused);
                assertThatThrownBy(() -> TapEventCodec.decodeChange(update, codecs, Map.of()))
                        .isInstanceOfSatisfying(TapstateException.class, CopyWideIntegerTest::refused);
            }
        }
    }

    private record DriverValue(Number value) {}

    private static final class DriverNumber extends TapValue<Number, TapNumber> {
        DriverNumber(Number number) { value = number; }
        @Override public TapType createDefaultTapType() { return new TapNumber(); }
        @Override public Class<? extends TapType> tapTypeClass() { return TapNumber.class; }
    }

    @Test
    void registeredNumberWrappersCannotBypassIntegerPrecisionAtCapture() {
        codecs.registerToTapValue(DriverValue.class, (value, type) -> new DriverNumber(((DriverValue) value).value()));
        var invalid = new DriverValue(BigInteger.TEN.pow(34).add(BigInteger.ONE));
        var row = Map.<String, Object>of("v", List.of(Map.of("n", invalid)));
        var insert = TapInsertRecordEvent.create().table("items").after(row);
        var update = TapUpdateRecordEvent.create().table("items").before(row).after(Map.of("v", 1));
        assertThatThrownBy(() -> TapEventCodec.decodeSnapshotRow(insert, codecs, Map.of()))
                .isInstanceOfSatisfying(TapstateException.class, CopyWideIntegerTest::refused);
        assertThatThrownBy(() -> TapEventCodec.decodeChange(insert, codecs, Map.of()))
                .isInstanceOfSatisfying(TapstateException.class, CopyWideIntegerTest::refused);
        assertThatThrownBy(() -> TapEventCodec.decodeChange(update, codecs, Map.of()))
                .isInstanceOfSatisfying(TapstateException.class, CopyWideIntegerTest::refused);
    }

    @Test
    void registeredNumberWrappersKeepAnExactWideIntegerForDelivery() {
        codecs.registerToTapValue(DriverValue.class, (value, type) -> new DriverNumber(((DriverValue) value).value()));
        var exact = BigInteger.TEN.pow(38);
        var insert = TapInsertRecordEvent.create().table("items").after(Map.of("n", new DriverValue(exact)));
        for (var image : List.of(TapEventCodec.decodeSnapshotRow(insert, codecs, Map.of()),
                TapEventCodec.decodeChange(insert, codecs, Map.of()))) {
            assertThat(ConvertedValue.unwrap(image.after().get("n"))).isEqualTo(exact);
            var carrier = (ConvertedValue) image.after().get("n");
            assertThat(carrier.value()).isEqualTo(new ConvertedValue(exact, null, "WideInteger", null, null));
            var target = new TapCodecsRegistry().registerFromTapValue(TapNumberValue.class,
                    number -> "exact:" + number.numberValue());
            assertThat(((TapInsertRecordEvent) TapEventCodec.encode(image, target)).getAfter())
                    .containsExactly(Map.entry("n", "exact:" + exact));
            assertThat(((TapInsertRecordEvent) TapEventCodec.encode(image, codecs)).getAfter())
                    .containsExactly(Map.entry("n", new BigDecimal(exact)));
        }
    }

    @Test
    void freshDoubleWrappersDoNotLookLikeRetainedApproximateKeys() {
        checkRegisteredNumber(0.1d, 0.1d);
    }

    @Test
    void wrappedIntegersRetainTheirPhysicalTypeAndReverseCodec() {
        checkRegisteredNumber(BigInteger.ONE, BigInteger.ONE);
        checkRegisteredNumber((byte) 5, 5L);
        checkRegisteredNumber((short) 7, 7L);
        checkRegisteredNumber(25, 25L);
        checkRegisteredNumber(25L, 25L);
        checkRegisteredNumber(0.1f, (double) 0.1f);
        checkRegisteredNumber(new BigDecimal("7.00"), new BigDecimal("7.00"));
    }

    private void checkRegisteredNumber(Number original, Number supported) {
        var source = new TapCodecsRegistry();
        source.registerToTapValue(DriverValue.class, (value, type) -> new DriverNumber(((DriverValue) value).value()));
        var insert = TapInsertRecordEvent.create().table("items").after(Map.of("n", new DriverValue(original)));
        for (var event : List.of(TapEventCodec.decodeSnapshotRow(insert, source, Map.of()),
                TapEventCodec.decodeChange(insert, source, Map.of()))) {
            var field = (ConvertedValue) event.after().get("n");
            var target = new TapCodecsRegistry().registerFromTapValue(TapNumberValue.class,
                    number -> {
                        if (!original.equals(supported)) assertThat(number.getOriginValue()).isEqualTo(original);
                        return new DriverValue(number.numberValue());
                    });
            assertThat(((TapInsertRecordEvent) TapEventCodec.encode(event, target)).getAfter())
                    .containsExactly(Map.entry("n", new DriverValue(supported)));
            assertThat(((TapInsertRecordEvent) TapEventCodec.encode(event, codecs)).getAfter())
                    .containsExactly(Map.entry("n", original));
            var calls = new java.util.ArrayList<String>();
            var decline = new TapCodecsRegistry().registerFromTapValue(TapNumberValue.class, value -> {
                calls.add("value");
                return null;
            });
            var declineWithField = new TapCodecsRegistry().registerFromTapValueV2(TapNumberValue.class, (value, column) -> {
                calls.add("field");
                return null;
            });
            for (var fallback : List.of(decline, declineWithField)) {
                assertThat(((TapInsertRecordEvent) TapEventCodec.encode(event, fallback)).getAfter())
                        .containsExactly(Map.entry("n", original));
            }
            assertThat(calls).containsExactly("value", "field");
            assertThat(field.valueKind()).isEqualTo("ExactNumber");
        }
    }

    private record DriverDecimal(BigDecimal value) { }

    @Test
    void decimalsRetainExactValuesAndRejectPrecisionOrExponentLossWithoutTheInput() {
        var raw = new TapCodecsRegistry().registerToTapValue(DriverDecimal.class,
                (v, type) -> new TapRawValue(((DriverDecimal) v).value()));
        var number = new TapCodecsRegistry().registerToTapValue(DriverDecimal.class,
                (v, type) -> TapNumberValue.ofNumber(((DriverDecimal) v).value()));
        for (String text : List.of("1E+6144", "1E-6176", "-10E-6177", "0.0000",
                "1234567890123456789012345678901234.0000")) {
            var value = new BigDecimal(text);
            var input = TapInsertRecordEvent.create().table("items").after(Map.of("n", value));
            var event = TapEventCodec.decodeChange(input, codecs, Map.of());
            assertThat(((TapInsertRecordEvent) TapEventCodec.encode(event, codecs)).getAfter()).containsEntry("n", value);
            assertThat(new Decimal128(value).bigDecimalValue()).isEqualByComparingTo(value);
        }
        for (String text : List.of("1E+6145", "-1E-6177", "1.1E-6176", "12345678901234567890123456789012345.000")) {
            var value = new BigDecimal(text);
            for (var registry : List.of(raw, number)) {
                for (var wrapped : List.of(value, new TapRawValue(value),
                        TapNumberValue.ofNumber(value), new DriverDecimal(value))) {
                    var nested = Map.<String, Object>of("secret", List.of(Map.of("v", wrapped)));
                    var insert = TapInsertRecordEvent.create().table("items").after(nested);
                    var update = TapUpdateRecordEvent.create().table("items").before(nested).after(Map.of("n", 1));
                    assertThatThrownBy(() -> TapEventCodec.decodeSnapshotRow(insert, registry, Map.of()))
                            .isInstanceOfSatisfying(TapstateException.class, failure -> decimalFailure(failure, text));
                    assertThatThrownBy(() -> TapEventCodec.decodeChange(update, registry, Map.of()))
                            .isInstanceOfSatisfying(TapstateException.class, failure -> decimalFailure(failure, text));
                }
            }
        }
    }

    private static void decimalFailure(TapstateException failure, String text) {
        assertThat(failure.code()).isEqualTo(RowValueError.DECIMAL_NOT_EXACT);
        assertThat(failure.args()).containsExactlyEntriesOf(Map.of("targetType", "Decimal128"));
        assertThat(failure.getMessage()).doesNotContain("secret", text);
        assertThat(failure.getCause()).isNull();
    }

    private static void refused(TapstateException failure) {
        assertThat(failure.code()).isEqualTo(RowValueError.INTEGER_NOT_EXACT);
        assertThat(failure.args()).containsOnlyKeys("targetType").containsEntry("targetType", "Decimal128");
        assertThat(failure.getMessage()).doesNotContain("must-not-appear", "1000000000");
    }
}
