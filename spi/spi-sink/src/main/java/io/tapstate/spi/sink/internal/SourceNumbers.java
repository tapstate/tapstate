package io.tapstate.spi.sink.internal;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.ConvertedValue;
import io.tapstate.core.event.RowValueError;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.Map;

/** Physical boxes for untouched source numbers. Only their normalized payload participates in keys. */
public final class SourceNumbers {
    private SourceNumbers() { }

    /** A historic Double view may already have discarded digits of the source number. */
    public static boolean hasLegacyNumber(Object value) {
        if (value instanceof ConvertedValue carrier) {
            return "TapNumberValue".equals(carrier.valueKind()) && carrier.value() instanceof Double
                    || hasLegacyNumber(carrier.value());
        }
        if (value instanceof Map<?, ?> map) return hasLegacyNumber(map.values());
        if (value instanceof Object[] array) {
            for (Object item : array) if (hasLegacyNumber(item)) return true;
        }
        if (value instanceof java.util.Collection<?> items) {
            for (Object item : items) if (hasLegacyNumber(item)) return true;
        }
        return false;
    }

    public static Object carry(Number value) {
        String kind = switch (value) {
            case Byte ignored -> "Int8";
            case Short ignored -> "Int16";
            case Integer ignored -> "Int32";
            case BigInteger n when n.bitLength() < Long.SIZE -> "BigInteger";
            case BigInteger n -> {
                exactDecimal(n);
                yield "WideInteger";
            }
            case Float ignored -> "Float32";
            default -> null;
        };
        return kind == null ? value : new ConvertedValue(logical(value), null, kind, null, null);
    }

    /** A Decimal128 integer can have trailing zeros beyond its 34 significant digits. */
    public static BigDecimal exactDecimal(BigInteger value) {
        var decimal = new BigDecimal(value);
        if (decimal.precision() > 6145 || decimal.stripTrailingZeros().precision() > 34) {
            throw new TapstateException(RowValueError.INTEGER_NOT_EXACT, Map.of("targetType", "Decimal128"), null);
        }
        return decimal;
    }

    /** A direct integer projection can read an exact source integer or its decimal replica image. */
    public static boolean preserveInteger(Object value) {
        if (value instanceof BigInteger) return true;
        return value instanceof BigDecimal decimal
                && (decimal.compareTo(BigDecimal.valueOf(Long.MIN_VALUE)) < 0
                        || decimal.compareTo(BigDecimal.valueOf(Long.MAX_VALUE)) > 0)
                && decimal.stripTrailingZeros().scale() <= 0;
    }

    public static Number logical(Number value) {
        if (value instanceof Byte || value instanceof Short || value instanceof Integer
                || value instanceof BigInteger n && n.bitLength() < Long.SIZE) {
            return value.longValue();
        }
        if (value instanceof Float n) return n.doubleValue();
        return value;
    }

    public static boolean marked(ConvertedValue value) {
        return validPayload(value, false);
    }

    /** A future kind can still carry a portable value. A known box must fit its declared width. */
    public static boolean malformed(ConvertedValue value) {
        return !validPayload(value, true);
    }

    private static boolean validPayload(ConvertedValue value, boolean unknown) {
        return switch (value.valueKind()) {
            case "Int8" -> value.value() instanceof Long n && n == n.byteValue();
            case "Int16" -> value.value() instanceof Long n && n == n.shortValue();
            case "Int32" -> value.value() instanceof Long n && n == n.intValue();
            case "BigInteger" -> value.value() instanceof Long;
            case "WideInteger" -> value.value() instanceof BigInteger;
            case "Float32" -> value.value() instanceof Double n && Double.compare(n, n.floatValue()) == 0;
            case null, default -> unknown;
        };
    }

    /** The source box, never a width inferred from the magnitude of a normalized value. */
    public static Number restore(ConvertedValue value) {
        var number = (Number) value.value();
        return switch (value.valueKind()) {
            case "Int8" -> number.byteValue();
            case "Int16" -> number.shortValue();
            case "Int32" -> Math.toIntExact(number.longValue());
            case "BigInteger" -> BigInteger.valueOf(number.longValue());
            case "WideInteger" -> exactDecimal((BigInteger) number);
            case "Float32" -> number.floatValue();
            default -> throw new IllegalArgumentException("unrecognized source number");
        };
    }
}
