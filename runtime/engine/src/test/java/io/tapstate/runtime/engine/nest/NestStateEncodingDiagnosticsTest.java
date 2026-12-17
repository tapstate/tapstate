package io.tapstate.runtime.engine.nest;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.Bytes;
import io.tapstate.core.event.SourceOrder;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class NestStateEncodingDiagnosticsTest {
    @Test void aValueTheObjectStreamCannotEncodeReportsItsOwnCode() {
        var root = new RootAssembly();
        root.applyRoot(Map.of("value", new Object()), new SourceOrder(1, 1));
        assertThatThrownBy(() -> StateWaveSize.encode(root))
                .isInstanceOfSatisfying(TapstateException.class, failure ->
                        assertThat(failure.code()).isEqualTo(NestError.STATE_VALUE_NOT_SERIALIZABLE));
    }

    @Test void unsupportedKeyNamesItsSourceFieldAndPurpose() {
        var row = Map.<String, Object>of("parent_id", new Bytes((byte) 4, new byte[]{1}));
        assertThatThrownBy(() -> NestKeys.stateKeyOf(row, List.of("parent_id"),
                "nest.test", "billing.claim", "parent link"))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(NestError.UNSUPPORTED_KEY_TYPE);
                    assertThat(failure.args()).containsEntry("source", "billing.claim")
                            .containsEntry("field", "parent_id").containsEntry("purpose", "parent link")
                            .containsEntry("actual", Bytes.class.getName()).containsKey("supported");
                });
        assertThat(NestKeys.valuesOf(Map.of("id", new BigDecimal("100.00")), List.of("id"), "nest.test"))
                .containsExactly(new BigDecimal("100"));
    }
}
