package io.tapstate.adapters.pdk;

import static org.assertj.core.api.Assertions.assertThat;

import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.type.TapDateTime;
import io.tapdata.entity.schema.value.TapRawValue;
import io.tapstate.core.event.ConvertedValue;
import io.tapstate.spi.sink.internal.DocumentIdentity;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.time.ZonedDateTime;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class CopySourceTimeTest {
    private final TapCodecsRegistry codecs = new TapCodecsRegistry();

    @Test
    void typedRawClocksReachTheReverseCodecWithTheirSourceDescriptor() {
        var value = ZonedDateTime.parse("2026-11-01T01:30:12.123456789-05:00[America/New_York]");
        var target = new TapCodecsRegistry().registerFromTapValue(TapRawValue.class, raw -> {
            assertThat(raw.getTapType()).isNotNull();
            assertThat(raw.getTapType().getCannotWrite()).isTrue();
            assertThat(raw.getOriginType()).isEqualTo("native-time");
            return raw.getValue();
        });
        for (Object clock : List.of(value, value.toOffsetDateTime(), value.toLocalDateTime(),
                value.toLocalDate(), value.toLocalTime(), value.toOffsetDateTime().toOffsetTime())) {
            var type = new io.tapdata.entity.schema.type.TapRaw();
            type.setCannotWrite(true);
            var raw = new TapRawValue(clock);
            raw.setTapType(type);
            raw.setOriginType("native-time");
            var event = TapInsertRecordEvent.create().table("t").after(Map.of("clock", raw));
            var image = TapEventCodec.decodeChange(event, codecs, Map.of());
            var carried = (ConvertedValue) image.after().get("clock");
            assertThat(carried.temporalDescription()).isNull();
            var prior = new ConvertedValue(carried.value(), carried.originType(), carried.valueKind(),
                    carried.value() instanceof java.time.Instant ? "UTC" : null, null);
            assertThat(DocumentIdentity.same(carried, prior)).isTrue();
            assertThat(((TapInsertRecordEvent) TapEventCodec.encode(image, target)).getAfter())
                    .containsEntry("clock", clock);
        }
    }

    @Test
    void sourceZoneAndOffsetSurviveBothSidesOfAnOverlapWithoutChangingTheInstant() {
        var first = ZonedDateTime.parse("2026-11-01T01:30:12.123456789-04:00[America/New_York]");
        var second = first.withLaterOffsetAtOverlap();
        var offset = OffsetDateTime.parse("2026-01-12T12:34:56.987654321+05:45");
        assertThat(first.toInstant()).isNotEqualTo(second.toInstant());
        var row = Map.<String, Object>of("first", first, "second", second, "offset", offset,
                "nested", List.of(first, Map.of("second", second, "offset", offset)));
        var event = TapInsertRecordEvent.create().table("t").after(row);
        var image = TapEventCodec.decodeChange(event, codecs, Map.of());
        assertThat(ConvertedValue.unwrapRow(image.after())).containsEntry("first", first.toInstant())
                .containsEntry("second", second.toInstant()).containsEntry("offset", offset.toInstant());
        assertThat(((TapInsertRecordEvent) TapEventCodec.encode(image, codecs)).getAfter()).isEqualTo(row);
        var fields = Map.of("first", new TapField("first", "ts").tapType(new TapDateTime().withTimeZone(true)),
                "offset", new TapField("offset", "ts").tapType(new TapDateTime().withTimeZone(false)));
        var result = (TapInsertRecordEvent) TapEventCodec.encode(image, new PdkValueConversions(codecs), fields);
        assertThat(result.getAfter()).containsEntry("first", first).containsEntry("offset", offset);
    }

    @Test
    void identityUsesTheOriginalInstantWhileWritesRetainEachZone() {
        var first = ZonedDateTime.parse("2026-11-01T01:30:12.123456789-04:00[America/New_York]");
        var same = first.withZoneSameInstant(java.time.ZoneId.of("Asia/Kathmandu"));
        var later = first.withLaterOffsetAtOverlap();
        for (boolean boxed : List.of(false, true)) {
            assertThat(DocumentIdentity.same(key(first, boxed), key(same, boxed))).isTrue();
            assertThat(DocumentIdentity.same(key(first.toOffsetDateTime(), boxed), key(same.toOffsetDateTime(), boxed))).isTrue();
            assertThat(DocumentIdentity.same(key(first, boxed), key(same.toOffsetDateTime(), boxed))).isTrue();
            assertThat(DocumentIdentity.same(key(first, boxed), key(later, boxed))).isFalse();
        }
        assertThat(DocumentIdentity.same(key(first, false), key(first.toLocalDateTime(), false))).isFalse();
        assertThat(DocumentIdentity.same(key(first, true), key(first.toInstant(), true))).isTrue();
        assertThat(DocumentIdentity.same(key(first, false), key(first.toInstant(), false))).isFalse();
        assertThat(DocumentIdentity.same(key(first, false), key(same, true))).isFalse();
        var source = (ConvertedValue) key(first, false);
        var other = new ConvertedValue(source.value(), "different", source.valueKind(), source.typeDescription(), null);
        assertThat(DocumentIdentity.same(source, other)).isFalse();
    }

    private Object key(Object value, boolean boxed) {
        var input = TapInsertRecordEvent.create().table("t").after(Map.of("_id", boxed ? new TapRawValue(value) : value));
        var row = TapEventCodec.decodeChange(input, codecs, Map.of());
        assertThat(((TapInsertRecordEvent) TapEventCodec.encode(row, codecs)).getAfter()).containsEntry("_id", value);
        return row.after().get("_id");
    }

    @Test
    void localFieldsRetainTheWallClockAndDoNotAcquireAZone() {
        var values = List.of(LocalDateTime.parse("2026-11-01T01:30:12.123456789"), LocalDate.of(2024, 2, 29),
                LocalTime.parse("01:30:12.123456789"), OffsetTime.parse("07:45:12.123456789+05:45"));
        var raw = Map.<String, Object>of("local", values);
        var input = TapInsertRecordEvent.create().table("t").after(raw);
        var row = TapEventCodec.decodeSnapshotRow(input, codecs, Map.of());
        assertThat(ConvertedValue.unwrapRow(row.after())).isEqualTo(raw);
        assertThat(((TapInsertRecordEvent) TapEventCodec.encode(row, codecs)).getAfter()).isEqualTo(raw);
    }
}
