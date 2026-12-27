package io.tapstate.core.event.internal;

import io.tapstate.core.common.JsonReader;
import io.tapstate.core.event.ConvertedValue;

import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;

/** Validate the clock and optional raw descriptor before replaying a stored conversion. */
public final class ClockCarriers {
    private ClockCarriers() { }

    public static boolean malformed(ConvertedValue carrier) {
        var value = carrier.value();
        var description = carrier.typeDescription();
        try {
            boolean invalid;
            switch (carrier.valueKind()) {
                case "ZonedDateTime", "RawZonedDateTime", "OffsetDateTime", "RawOffsetDateTime" ->
                        invalid = invalidZone(carrier);
                case "LocalDateTime" -> invalid = !(value instanceof LocalDateTime) || !matches(value, description);
                case "LocalDate" -> invalid = !(value instanceof LocalDate) || !matches(value, description);
                case "LocalTime" -> invalid = !(value instanceof LocalTime) || !matches(value, description);
                case "OffsetTime" -> invalid = !(value instanceof OffsetTime) || !matches(value, description);
                case null, default -> { return false; }
            }
            return invalid || carrier.temporalDescription() != null;
        } catch (DateTimeException | IllegalArgumentException malformed) {
            return true;
        }
    }

    private static boolean matches(Object value, String description) {
        return description == null || value.toString().equals(typedClock(description));
    }

    private static boolean invalidZone(ConvertedValue carrier) {
        var zone = carrier.typeDescription();
        if (!(carrier.value() instanceof Instant instant) || zone == null) return true;
        // Only typed carriers can include a second, serialized type descriptor.
        if (zone.startsWith("[") && !carrier.valueKind().startsWith("Raw")) zone = typedClock(zone);
        var restored = carrier.valueKind().endsWith("OffsetDateTime")
                ? instant.atOffset(ZoneOffset.of(zone)).toInstant()
                : instant.atZone(ZoneId.of(zone)).toInstant();
        return !instant.equals(restored);
    }

    /** Parser failures can quote field contents. Only return a payload-free rejection. */
    public static String typedClock(String description) {
        try {
            if (JsonReader.parseUnique(description) instanceof List<?> parts && parts.size() == 2
                    && parts.getFirst() instanceof String clock && parts.getLast() instanceof String raw
                    && JsonReader.parseUnique(raw) instanceof Map<?, ?>) return clock;
        } catch (IllegalArgumentException invalid) {
            // Discard the parser message together with the stored value.
        }
        throw new IllegalArgumentException();
    }
}
