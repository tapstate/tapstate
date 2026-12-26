package io.tapstate.spi.sink.internal;

import io.tapstate.core.event.ConvertedValue;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Instant;
import java.util.Collection;
import java.util.Map;
import java.util.Objects;

/** Shared only by sink admission and the native writer's immutable document key check. */
public final class DocumentIdentity {
    private DocumentIdentity() { }

    /** A BSON document's field order is part of its identity, including documents nested inside it. */
    public static boolean same(Object before, Object after) {
        if (before == after) return true;
        if (before instanceof ConvertedValue left && SourceNumbers.marked(left)) {
            before = left.value();
        }
        if (after instanceof ConvertedValue right && SourceNumbers.marked(right)) {
            after = right.value();
        }
        if (before instanceof Map<?, ?> left && after instanceof Map<?, ?> right) {
            if (left.size() != right.size()) return false;
            var next = right.entrySet().iterator();
            for (var field : left.entrySet()) {
                var other = next.next();
                if (!Objects.equals(field.getKey(), other.getKey())
                        || !same(field.getValue(), other.getValue())) return false;
            }
            return true;
        }
        if (before instanceof Object[] left && after instanceof Object[] right) {
            if (left.length != right.length) return false;
            for (int i = 0; i < left.length; i++) if (!same(left[i], right[i])) return false;
            return true;
        }
        if (before instanceof Collection<?> left && after instanceof Collection<?> right) {
            if (left.size() != right.size()) return false;
            var next = right.iterator();
            for (Object item : left) {
                if (!same(item, next.next())) return false;
            }
            return true;
        }
        if (before instanceof ConvertedValue left && after instanceof ConvertedValue right) {
            return sameCarrier(left, right);
        }
        return Objects.deepEquals(before, after);
    }

    private static boolean sameCarrier(ConvertedValue left, ConvertedValue right) {
        if (!Objects.equals(left.originType(), right.originType())
                || !Objects.equals(left.temporalDescription(), right.temporalDescription())) return false;
        if (!Objects.equals(identityDescription(left), identityDescription(right))
                || !Objects.equals(logicalKind(left), logicalKind(right))) return false;
        if ("ExactNumber".equals(left.valueKind()) || "ExactNumber".equals(right.valueKind())) {
            return sameNumber(ConvertedValue.unwrap(left), ConvertedValue.unwrap(right));
        }
        return same(left.value(), right.value());
    }

    private static String logicalKind(ConvertedValue value) {
        return switch (value.valueKind()) {
            case "RawNumber", "RawZonedDateTime", "RawOffsetDateTime" -> "TapRawValue";
            case "OffsetDateTime" -> "ZonedDateTime";
            case "ExactNumber" -> "TapNumberValue";
            case null, default -> value.valueKind();
        };
    }

    // Only the source zone varies for these instant keys. Keep untyped raw clocks
    // distinct from clocks with a discovered type, as they were before restoration.
    private static String identityDescription(ConvertedValue value) {
        return switch (value.valueKind()) {
            case "ZonedDateTime", "OffsetDateTime", "RawZonedDateTime", "RawOffsetDateTime" ->
                    value.value() instanceof Instant ? null : value.typeDescription();
            case "LocalDate", "LocalDateTime", "LocalTime", "OffsetTime" ->
                    value.typeDescription() != null && value.typeDescription().startsWith("[") ? null : value.typeDescription();
            case null, default -> value.typeDescription();
        };
    }

    private static boolean sameNumber(Object left, Object right) {
        if (Objects.equals(left, right)) return true;
        var a = exactValue(left);
        var b = exactValue(right);
        return a != null && b != null && a.compareTo(b) == 0;
    }

    // Binary equality requires the exact value, not its shortest decimal rendering.
    @SuppressWarnings("java:S2111")
    private static BigDecimal exactValue(Object value) {
        return switch (value) {
            case Long n -> BigDecimal.valueOf(n);
            case BigInteger n -> new BigDecimal(n);
            case BigDecimal n -> n;
            case Double n when Double.isFinite(n) && Double.doubleToLongBits(n) != Long.MIN_VALUE -> new BigDecimal(n);
            case null, default -> null;
        };
    }
}
