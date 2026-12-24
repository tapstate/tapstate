package io.tapstate.adapters.pdk;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.schema.value.TapRawValue;
import io.tapdata.pdk.apis.entity.WriteListResult;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.RowValueError;
import io.tapstate.spi.sink.DdlPolicy;
import io.tapstate.spi.sink.WriteMode;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.time.OffsetTime;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class CopySourceValueWriterTest {
    private final List<TapRecordEvent> writes = new ArrayList<>();

    private PdkSinkWriter writer(Path directory) {
        var ref = new ConnectorRef(List.of(Synthetic.countingSink(directory)), "synthetic.CountingSink", "2.0.8", null);
        var connector = PdkConnector.open("demo", ref, Map.of());
        return new PdkSinkWriter(connector, (context, events, table, callback) -> {
            writes.addAll(events);
            callback.accept(new WriteListResult<>((long) events.size(), 0L, 0L));
        }, WriteMode.UPSERT, DdlPolicy.FAIL, Map.of());
    }

    @Test
    void writesExactSourceValuesThroughTheConnectorCallback(@TempDir Path directory) throws Exception {
        var zone = ZonedDateTime.parse("2026-11-01T01:30:12.123456789-05:00[America/New_York]");
        var local = LocalDateTime.parse("2026-11-01T01:30:12.123456789");
        var values = List.of((byte) -128, (short) 32767, 25, 25L, BigInteger.valueOf(25), 0.1f, -0.0f,
                Float.MIN_VALUE, Double.MAX_VALUE, new BigDecimal("0.1200"), zone, zone.toOffsetDateTime(),
                local, local.toLocalDate(), local.toLocalTime(), OffsetTime.parse("07:45:12.123456789+05:45"));
        var wide = BigInteger.TEN.pow(38);
        var source = Map.<String, Object>of("values", values, "zone", zone, "nested", Map.of("n", wide));
        var expected = Map.<String, Object>of("values", values, "zone", zone, "nested", Map.of("n", new BigDecimal(wide)));
        var insert = TapInsertRecordEvent.create().table("orders").after(source);
        var update = TapUpdateRecordEvent.create().table("orders").before(source).after(Map.of("qty", (byte) 1));
        var codecs = new TapCodecsRegistry();
        try (var writer = writer(directory)) {
            writer.write(List.of(TapEventCodec.decodeSnapshotRow(insert, codecs, Map.of()),
                    TapEventCodec.decodeChange(insert, codecs, Map.of()), TapEventCodec.decodeChange(update, codecs, Map.of())))
                    .toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
        assertThat(writes).hasSize(3);
        assertThat(((TapInsertRecordEvent) writes.get(0)).getAfter()).isEqualTo(expected);
        assertThat(((TapInsertRecordEvent) writes.get(1)).getAfter()).isEqualTo(expected);
        assertThat(((TapUpdateRecordEvent) writes.get(2)).getBefore()).isEqualTo(expected);
        assertThat(((TapUpdateRecordEvent) writes.get(2)).getAfter()).containsEntry("qty", (byte) 1);
    }

    @Test
    void explicitRawValuesKeepTheirTypesAndCannotBypassExactnessChecks(@TempDir Path directory) throws Exception {
        var zone = ZonedDateTime.parse("2026-11-01T01:30:12.123456789-04:00[America/New_York]");
        var values = List.of((byte) 1, (short) 1, 1, 1L, 1.25f, BigInteger.ONE, zone, zone.toOffsetDateTime(),
                zone.toLocalDateTime(), zone.toLocalDate(), zone.toLocalTime(), zone.toOffsetDateTime().toOffsetTime());
        var boxed = values.stream().map(TapRawValue::new).toList();
        var input = TapInsertRecordEvent.create().table("orders").after(Map.of("nested", boxed,
                "wide", new TapRawValue(BigInteger.TEN.pow(38))));
        var codecs = new TapCodecsRegistry();
        try (var writer = writer(directory)) {
            writer.write(List.of(TapEventCodec.decodeChange(input, codecs, Map.of())))
                    .toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
        assertThat(((TapInsertRecordEvent) writes.getFirst()).getAfter())
                .containsEntry("nested", values).containsEntry("wide", new BigDecimal(BigInteger.TEN.pow(38)));
        var bad = TapInsertRecordEvent.create().table("orders")
                .after(Map.of("value", new TapRawValue(BigInteger.TEN.pow(34).add(BigInteger.ONE))));
        assertThatThrownBy(() -> TapEventCodec.decodeChange(bad, codecs, Map.of()))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(RowValueError.INTEGER_NOT_EXACT));
    }

    @Test
    void aWideIntegerInALaterRowPreventsTheEntireWrite(@TempDir Path directory) {
        var ordinary = Envelope.insert(1L, "orders", Map.of("id", 1L), null);
        var invalid = Envelope.insert(2L, "orders", Map.of("nested", List.of(BigInteger.TEN.pow(34).add(BigInteger.ONE))), null);
        try (var writer = writer(directory)) {
            assertThatThrownBy(() -> writer.write(List.of(ordinary, invalid)).toCompletableFuture().get(5, TimeUnit.SECONDS))
                    .cause().isInstanceOfSatisfying(TapstateException.class,
                            failure -> assertThat(failure.code()).isEqualTo(RowValueError.INTEGER_NOT_EXACT));
        }
        assertThat(writes).isEmpty();
    }
}
