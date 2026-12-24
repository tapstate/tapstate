package io.tapstate.spi.sink.internal;

import io.tapstate.core.event.ConvertedValue;
import java.math.BigInteger;

/** Physical boxes for untouched source numbers. Only their normalized payload participates in keys. */
public final class SourceNumbers {
    private SourceNumbers() { }

    public static Object carry(Number value) {
        String kind = switch (value) {
            case Byte ignored -> "Int8";
            case Short ignored -> "Int16";
            case Integer ignored -> "Int32";
            case BigInteger n when n.bitLength() < Long.SIZE -> "BigInteger";
            case Float ignored -> "Float32";
            default -> null;
        };
        return kind == null ? value : new ConvertedValue(logical(value), null, kind, null, null);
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
        return switch (value.valueKind()) {
            case "Int8" -> value.value() instanceof Long n && n == n.byteValue();
            case "Int16" -> value.value() instanceof Long n && n == n.shortValue();
            case "Int32" -> value.value() instanceof Long n && n == n.intValue();
            case "BigInteger" -> value.value() instanceof Long;
            case "Float32" -> value.value() instanceof Double n && Double.compare(n, n.floatValue()) == 0;
            case null, default -> false;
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
            case "Float32" -> number.floatValue();
            default -> throw new IllegalArgumentException("unrecognized source number");
        };
    }
}
