package io.tapstate.adapters.pdk;

import static org.assertj.core.api.Assertions.assertThat;

import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.type.TapDateTime;
import io.tapstate.core.event.ConvertedValue;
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
