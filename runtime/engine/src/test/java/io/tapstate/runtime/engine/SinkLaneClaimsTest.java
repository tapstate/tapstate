package io.tapstate.runtime.engine;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.common.TapstateType;
import io.tapstate.core.event.ConvertedValue;
import io.tapstate.core.event.Envelope;
import io.tapstate.spi.sink.TargetKeyConstraints;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SinkLaneClaimsTest {
    @Test
    void aKeyMoveAcceptsTheSameNumericDocumentIdAcrossWidthsButRejectsOtherChanges() {
        var key = List.of("number");
        var claims = new SinkLaneClaims("copy", "orders", new SinkTarget("orders", key),
                new TargetKeyConstraints(List.of(key), true, false, Map.of("number", TapstateType.INT64)));
        var before = Map.<String, Object>of("number", 1L, "_id", new ConvertedValue(25L, null, "Int32", null, null));
        var after = Map.<String, Object>of("number", 2L, "_id", 25L);
        assertThat(claims.validateAdmission(Envelope.update(1L, "orders", before, after, null))).isTrue();
        for (Object changed : List.of(26L, "25", new ConvertedValue(25L, "other"))) {
            var event = Envelope.update(2L, "orders", before, Map.of("number", 2L, "_id", changed), null);
            assertThatThrownBy(() -> claims.validateAdmission(event)).isInstanceOf(TapstateException.class);
        }
    }
}
