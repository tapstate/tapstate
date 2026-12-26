package io.tapstate.runtime.engine;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.common.TapstateType;
import io.tapstate.core.event.ConvertedValue;
import io.tapstate.core.event.Envelope;
import io.tapstate.spi.sink.TargetKeyConstraints;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SinkLaneClaimsTest {
    private static boolean admit(Object oldId, Object newId) {
        var key = List.of("number");
        var claims = new SinkLaneClaims("copy", "orders", new SinkTarget("orders", key),
                new TargetKeyConstraints(List.of(key), true, false, Map.of("number", TapstateType.INT64)));
        return claims.validateAdmission(Envelope.update(1L, "orders", Map.of("number", 1L, "_id", oldId),
                Map.of("number", 2L, "_id", newId), null));
    }

    @Test
    void aKeyMoveAcceptsTheSameNumericDocumentIdAcrossWidthsButRejectsOtherChanges() {
        var qty = new ConvertedValue(25L, null, "Int32", null, null);
        assertThat(admit(qty, 25L)).isTrue();
        for (Object changed : List.of(26L, "25", new ConvertedValue(25L, "other"))) {
            assertThatThrownBy(() -> admit(qty, changed)).isInstanceOf(TapstateException.class);
        }
    }

    @Test
    void aNestedIntegerIsTheSameIdInsideDocumentsAndArrays() {
        var qty = new ConvertedValue(25L, null, "Int32", null, null);
        assertThat(admit(Map.of("sub", qty), Map.of("sub", 25L))).isTrue();
        assertThat(admit(Map.of("sub", List.of(qty)), Map.of("sub", List.of(25L)))).isTrue();
        assertThat(admit(new Object[] {qty, new byte[] {1}}, new Object[] {25L, new byte[] {1}})).isTrue();
        assertThatThrownBy(() -> admit(new Object[] {qty}, new Object[] {26L})).isInstanceOf(TapstateException.class);
        assertThatThrownBy(() -> admit(new Object[] {qty}, new Object[] {25L, 1L})).isInstanceOf(TapstateException.class);
        var left = new ConvertedValue(Map.of("sub", List.of(qty)), "DOCUMENT", "TapMapValue", "a", null);
        var right = new ConvertedValue(Map.of("sub", List.of(25L)), "DOCUMENT", "TapMapValue", "a", null);
        assertThat(admit(left, right)).isTrue();
        assertThatThrownBy(() -> admit(left, new ConvertedValue(right.value(), "DOCUMENT", "TapMapValue", "b", null)))
                .isInstanceOf(TapstateException.class);
        assertThatThrownBy(() -> admit(Map.of("sub", new ConvertedValue("25", "OBJECT_ID")), Map.of("sub", "25")))
                .isInstanceOf(TapstateException.class);
        var ordered = new LinkedHashMap<String, Object>();
        ordered.put("a", qty);
        ordered.put("b", 1L);
        assertThatThrownBy(() -> admit(ordered, new LinkedHashMap<>(ordered.reversed())))
                .isInstanceOf(TapstateException.class);
    }
}
