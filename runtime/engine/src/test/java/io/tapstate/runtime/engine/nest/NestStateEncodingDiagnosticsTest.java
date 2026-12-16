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
    @Test void aValueTheColdFormatCannotEncodeReportsItsOwnCode() {
        var root = new RootAssembly();
        root.applyRoot(Map.of("value", new Object()), new SourceOrder(1, 1));
        assertThatThrownBy(() -> NestStateEncoding.encode(root))
                .isInstanceOfSatisfying(TapstateException.class, failure ->
                        assertThat(failure.code()).isEqualTo(NestError.STATE_VALUE_NOT_SERIALIZABLE));
    }


    @Test void typedPrivateRowRoundTripsWithItsOriginalFieldOrderAndConversionMetadata() {
        var instant = java.time.Instant.parse("2026-12-11T01:02:03.123456789Z");
        var converted = new io.tapstate.core.event.ConvertedValue(
                new Bytes((byte) 4, new byte[]{1, 2}), "BINARY", "TapBinary", "source metadata\uD800", null);
        var row = new java.util.LinkedHashMap<String, Object>();
        row.put("$numberInt", "ordinary source field");
        row.put("explicitNull", null);
        row.put("UTF-16 \uD800", "value \uD800");
        row.put("values", List.of(7, 7L, "7", new BigDecimal("7.00"), instant, converted));

        byte[] encoded = NestStateEncoding.encode(row);
        assertThat(NestStateEncoding.decode("lookup", encoded)).isEqualTo(row);
        var read = (Map<?, ?>) NestStateEncoding.decode("lookup", encoded);
        assertThat(List.copyOf(read.keySet())).isEqualTo(List.copyOf(row.keySet()));
        assertThat(read.containsKey("missing")).isFalse();
        var primitive = Map.of("array", new int[]{9, 2});
        var restored = (Map<?, ?>) NestStateEncoding.decode("lookup", NestStateEncoding.encode(primitive));
        assertThat((int[]) restored.get("array")).containsExactly(9, 2);
    }

    @Test void parkedChangesRetainOrderAndTheirHandoverAndTargetHistory() {
        var order = new SourceOrder(1, 17);
        var position = new io.tapstate.core.event.ChainPosition(order, "the original token");
        var child = List.<Object>of(41, 41L, "41");
        var positions = Map.of("orders", position);
        var reference = new ElementRef(List.of("items"), 41, child, null);
        var first = new NestElement(reference, Map.of("sku", "before"), order, positions);
        var second = new NestElement(reference, null, new SourceOrder(1, 18), positions);
        var move = new ParkedSubtree.Move(List.of(41), List.of(42), order,
                new RootMoveAcks.Ticket(new java.util.UUID(2, 3), new java.util.UUID(5, 7), 11));
        var target = new NestBinding.OutputTarget("sink\uD800", "orders\uD800", "source\uD800",
                List.of("id\uD800"), List.of("conflict\uD800"));
        var history = NestOutputHistory.initialized(Map.of(target,
                new NestOutputHistory.Last(true, Map.of("id\uD800", 41L), positions)));
        var parked = new ParkedSubtree(List.of(first, second), 2, new ParkedSubtree.Transfer(move, history));

        assertThat(NestStateEncoding.decode("parking", NestStateEncoding.encode(parked))).isEqualTo(parked);
    }

    @Test void requiredFieldsAndUnknownPayloadVersionsAreReportedWithoutDisclosingRows() {
        var encoded = new String(NestStateEncoding.encode(new RootAssembly()), java.nio.charset.StandardCharsets.UTF_8);
        var changed = List.of(encoded.replace("rootRow", "private-value"),
                encoded.replace("\"payloadVersion\":{\"$numberInt\":\"1\"}", "\"payloadVersion\":{\"$numberInt\":\"2\"}"));
        var fields = List.of("operator-state", "operator-state-payload-version-2");
        for (int i = 0; i < changed.size(); i++) {
            byte[] invalid = changed.get(i).getBytes(java.nio.charset.StandardCharsets.UTF_8);
            String field = fields.get(i);
            assertThatThrownBy(() -> NestStateEncoding.decode("root", invalid))
                    .isInstanceOfSatisfying(TapstateException.class, error -> {
                        assertThat(error.code()).isEqualTo(io.tapstate.spi.store.IoError.DOCUMENT_UNREADABLE);
                        assertThat(error.args()).containsEntry("field", field);
                        assertThat(error.getCause()).isNull();
                    });
        }
    }

    @Test void arraysKeepTheirLeafTypeAndDimensions() {
        for (Object array : List.of(new int[][]{{1, 2}, {3}}, new Short[]{1, 2},
                new java.time.Instant[]{java.time.Instant.EPOCH}, new String[][]{{"x"}})) {
            var restored = (Map<?, ?>) NestStateEncoding.decode("lookup", NestStateEncoding.encode(Map.of("v", array)));
            assertThat(java.util.Objects.deepEquals(restored.get("v"), array)).isTrue();
        }
    }

    @Test void restoredReferenceTuplesAddressTheSameHazelcastEntry() {
        var key = NestKeys.stateKeyOf(Map.of("id", 41), List.of("id"), "nest.test", "source", "root");
        var restored = NestStateEncoding.decodeRoute(NestStateEncoding.encodeRoute(key));
        var serialization = new com.hazelcast.internal.serialization.impl.DefaultSerializationServiceBuilder().build();
        try {
            com.hazelcast.internal.serialization.Data restoredData = serialization.toData(restored);
            com.hazelcast.internal.serialization.Data originalData = serialization.toData(key);
            assertThat(restoredData).isEqualTo(originalData);
        } finally {
            serialization.dispose();
        }
    }

    @Test void deeplyNestedSourceMapsRoundTrip() {
        Object nested = "leaf";
        for (int i = 0; i < 75; i++) nested = Map.of("level", nested);
        var row = Map.of("v", nested);
        assertThat(NestStateEncoding.decode("lookup", NestStateEncoding.encode(row))).isEqualTo(row);
    }

    @Test void elementPathsPreserveUtf16CodeUnits() {
        var path = List.of("items\uD800");
        var ref = new ElementRef(path, 1, List.of(2), null);
        var parked = new ParkedSubtree(List.of(new NestElement(ref, Map.of("id", 2),
                new SourceOrder(1, 1), Map.of())), 1, null);
        assertThat(NestStateEncoding.decode("parking", NestStateEncoding.encode(parked))).isEqualTo(parked);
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
