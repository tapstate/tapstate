package io.tapstate.adapters.pdk;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.tapdata.entity.codec.TapCodecsRegistry;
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
        var original = new BigDecimal("12345678901234567890123456789012345.000");
        var event = TapInsertRecordEvent.create().table("items").after(Map.of("n", original));
        assertThat(TapEventCodec.decodeChange(event, codecs, Map.of()).after()).containsEntry("n", original);
    }

    private static void refused(TapstateException failure) {
        assertThat(failure.code()).isEqualTo(RowValueError.INTEGER_NOT_EXACT);
        assertThat(failure.args()).containsOnlyKeys("targetType").containsEntry("targetType", "Decimal128");
        assertThat(failure.getMessage()).doesNotContain("must-not-appear", "1000000000");
    }
}
